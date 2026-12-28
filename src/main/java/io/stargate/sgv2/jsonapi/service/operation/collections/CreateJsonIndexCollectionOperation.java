package io.stargate.sgv2.jsonapi.service.operation.collections;

import static io.stargate.sgv2.jsonapi.exception.ErrorFormatters.errVars;
import static io.stargate.sgv2.jsonapi.util.CqlIdentifierUtil.cqlIdentifierToMessageString;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.cql.AsyncResultSet;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.datastax.oss.driver.api.core.metadata.Metadata;
import com.datastax.oss.driver.api.core.metadata.schema.TableMetadata;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.request.RequestContext;
import io.stargate.sgv2.jsonapi.exception.SchemaException;
import io.stargate.sgv2.jsonapi.service.cqldriver.executor.QueryExecutor;
import io.stargate.sgv2.jsonapi.service.operation.Operation;
import io.stargate.sgv2.jsonapi.service.schema.EmbeddingSourceModel;
import io.stargate.sgv2.jsonapi.service.schema.SimilarityFunction;
import io.stargate.sgv2.jsonapi.service.schema.collections.CollectionSchemaObject;
import io.stargate.sgv2.jsonapi.service.schema.collections.JsonIndexCollectionSchema;
import io.stargate.sgv2.jsonapi.service.schema.collections.spec.SuperShreddingTablePredicate;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * Creates a collection of the JSON index backend: the table, then its index, both {@code IF NOT
 * EXISTS}, so that running it again completes a creation that stopped half way. It returns when the
 * index serves.
 *
 * <p>The {@code indexing} of the collection goes to the index as its indexed or excluded paths; it
 * is fixed at creation.
 *
 * <p>The limit on the collections of the database applies. The one on its indexes does not: a
 * collection has one index, and the database refuses the tables with an index beyond its own limit.
 *
 * <p>On a collection that exists, with the same other options, the sort paths of the command are
 * applied: a new path gets a path index, which the index builds in the background, and the path
 * index of a path that is gone is dropped. The paths the index of the collection was created with
 * stay: without one of them the command is for a collection with other settings.
 *
 * @param sortPaths the paths the index can sort on
 * @param sortPathsGiven whether the command has them: without, an existing collection keeps its own
 * @param definition the operation for a super shredding collection with the same options, used for
 *     the table comment, which has the same form with the backend added
 */
public record CreateJsonIndexCollectionOperation(
    List<String> sortPaths, boolean sortPathsGiven, CreateCollectionOperation definition)
    implements Operation<CollectionSchemaObject> {

  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
  private static final SuperShreddingTablePredicate SUPER_SHREDDING =
      new SuperShreddingTablePredicate();
  private static final Duration PROBE_INTERVAL = Duration.ofMillis(50);
  private static final Duration PROBE_TIMEOUT = Duration.ofSeconds(30);

  @Override
  public Uni<Supplier<CommandResult>> execute(
      RequestContext requestContext, QueryExecutor queryExecutor) {

    var keyspace = definition.commandContext().schemaObject().identifier().keyspace();
    var table = definition.collectionName();
    var comment = JsonIndexCollectionSchema.commentWithBackend(definition.generateTableComment());
    var delay = Duration.ofMillis(definition.ddlDelayMillis());
    var indexing = definition.indexingDesc();
    List<PathIndexChange> pathIndexChanges = new ArrayList<>();

    return queryExecutor
        .getDriverMetadata(requestContext)
        .map(Metadata::getKeyspaces)
        .flatMap(
            keyspaces -> {
              var keyspaceMetadata = keyspaces.get(keyspace);
              if (keyspaceMetadata == null) {
                return Uni.createFrom()
                    .failure(
                        SchemaException.Code.UNKNOWN_KEYSPACE.get(
                            errVars(definition.commandContext().schemaObject())));
              }
              TableMetadata existing = keyspaceMetadata.getTable(table).orElse(null);
              if (existing != null && !JsonIndexCollectionSchema.isCollection(existing)) {
                return Uni.createFrom()
                    .failure(
                        SchemaException.Code.EXISTING_TABLE_NOT_DATA_API_COLLECTION.get(
                            Map.of("tableName", cqlIdentifierToMessageString(table))));
              }
              if (existing == null) {
                // the limit is for the database, whatever the backend of its collections
                long collections =
                    keyspaces.values().stream()
                        .flatMap(each -> each.getTables().values().stream())
                        .filter(
                            each ->
                                JsonIndexCollectionSchema.isCollection(each)
                                    || SUPER_SHREDDING.test(each))
                        .count();
                int maxCollections = definition.dbLimitsConfig().maxCollections();
                if (collections >= maxCollections) {
                  return Uni.createFrom()
                      .failure(
                          SchemaException.Code.TOO_MANY_COLLECTIONS.get(
                              Map.of(
                                  "table",
                                  cqlIdentifierToMessageString(table),
                                  "collectionCount",
                                  String.valueOf(collections),
                                  "collectionMaxCount",
                                  String.valueOf(maxCollections))));
                }
              }
              if (existing != null) {
                // read before any change: what the collection has now
                List<String> documentPaths = JsonIndexCollectionSchema.documentSortPaths(existing);
                if (sortPathsGiven && documentPaths != null) {
                  pathIndexChanges.addAll(pathIndexChanges(keyspace, existing, documentPaths));
                }
              }
              if (existing != null
                  && (!sameSettings(requestContext, existing, comment)
                      || !keepsDocumentSortPaths(existing))) {
                return Uni.createFrom()
                    .failure(
                        SchemaException.Code.EXISTING_COLLECTION_DIFFERENT_SETTINGS.get(
                            Map.of("collectionName", cqlIdentifierToMessageString(table))));
              }
              return queryExecutor.executeCreateSchemaChange(
                  requestContext, JsonIndexCollectionSchema.createTable(keyspace, table, comment));
            })
        .flatMap(
            created ->
                delay.isZero()
                    ? Uni.createFrom().item(created)
                    : Uni.createFrom().item(created).onItem().delayIt().by(delay))
        .flatMap(
            ignored ->
                queryExecutor.executeCreateSchemaChange(
                    requestContext,
                    JsonIndexCollectionSchema.createIndex(
                        keyspace,
                        table,
                        sortPaths,
                        indexing == null ? null : indexing.allow(),
                        indexing == null ? null : indexing.deny())))
        .flatMap(ignored -> awaitQueryable(requestContext, queryExecutor, keyspace, table))
        .flatMap(
            ignored -> {
              // one after the other: schema changes; the builds are not waited for
              Uni<AsyncResultSet> changes = Uni.createFrom().nullItem();
              for (PathIndexChange change : pathIndexChanges) {
                changes =
                    changes.flatMap(
                        done ->
                            change.drop()
                                ? queryExecutor.executeDropSchemaChange(
                                    requestContext, change.statement())
                                : queryExecutor.executeCreateSchemaChange(
                                    requestContext, change.statement()));
              }
              return changes;
            })
        .map(ignored -> new SchemaChangeResult(true));
  }

  private record PathIndexChange(boolean drop, SimpleStatement statement) {}

  /**
   * A table without its index is a creation that stopped half way: this one completes it. Without
   * sort paths in the command the collection keeps its own.
   */
  private boolean keepsDocumentSortPaths(TableMetadata existing) {
    List<String> documentPaths = JsonIndexCollectionSchema.documentSortPaths(existing);
    return documentPaths == null || !sortPathsGiven || sortPaths.containsAll(documentPaths);
  }

  /** Drops first: a path index that is not needed any more, then one for each new path. */
  private List<PathIndexChange> pathIndexChanges(
      CqlIdentifier keyspace, TableMetadata existing, List<String> documentPaths) {
    var pathIndexes = JsonIndexCollectionSchema.pathIndexes(existing);
    List<PathIndexChange> changes = new ArrayList<>();
    pathIndexes.forEach(
        (path, index) -> {
          if (!sortPaths.contains(path)) {
            changes.add(
                new PathIndexChange(true, JsonIndexCollectionSchema.dropIndex(keyspace, index)));
          }
        });
    for (String path : sortPaths) {
      if (!documentPaths.contains(path) && !pathIndexes.containsKey(path)) {
        changes.add(
            new PathIndexChange(
                false,
                JsonIndexCollectionSchema.createPathIndex(keyspace, existing.getName(), path)));
      }
    }
    return changes;
  }

  /** Whether the collection that exists has the options of this command. */
  private static boolean sameSettings(
      RequestContext requestContext, TableMetadata existing, String comment) {
    var existingSettings =
        CollectionSchemaObject.getCollectionSettings(requestContext, existing, OBJECT_MAPPER);
    var newSettings =
        CollectionSchemaObject.createCollectionSettings(
            requestContext,
            existing,
            false,
            0,
            SimilarityFunction.fromApiNameOrDefault(null).orElseThrow(),
            EmbeddingSourceModel.fromApiNameOrDefault(null).orElseThrow(),
            comment,
            OBJECT_MAPPER);
    return existingSettings.equals(newSettings);
  }

  /**
   * Completes when the index of the collection answers a query. The read is at the consistency of
   * reads: with several nodes it does not prove that each of them serves.
   */
  static Uni<AsyncResultSet> awaitQueryable(
      RequestContext requestContext,
      QueryExecutor queryExecutor,
      CqlIdentifier keyspace,
      CqlIdentifier table) {
    var probe = JsonIndexStatements.probe(keyspace, table);
    return Uni.createFrom()
        .deferred(() -> queryExecutor.executeRead(requestContext, probe, Optional.empty(), 1))
        .onFailure()
        .retry()
        .withBackOff(PROBE_INTERVAL, PROBE_INTERVAL.multipliedBy(10))
        .expireIn(PROBE_TIMEOUT.toMillis());
  }
}
