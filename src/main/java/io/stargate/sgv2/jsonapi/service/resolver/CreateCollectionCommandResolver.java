package io.stargate.sgv2.jsonapi.service.resolver;

import static io.stargate.sgv2.jsonapi.util.ApiOptionUtils.getOrDefault;
import static io.stargate.sgv2.jsonapi.util.CqlIdentifierUtil.cqlIdentifierFromUserInput;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.annotations.VisibleForTesting;
import io.stargate.sgv2.jsonapi.api.model.command.CommandContext;
import io.stargate.sgv2.jsonapi.api.model.command.impl.CreateCollectionCommand;
import io.stargate.sgv2.jsonapi.api.model.command.impl.VectorizeConfig;
import io.stargate.sgv2.jsonapi.config.DatabaseLimitsConfig;
import io.stargate.sgv2.jsonapi.config.DocumentLimitsConfig;
import io.stargate.sgv2.jsonapi.config.OperationsConfig;
import io.stargate.sgv2.jsonapi.config.constants.DocumentConstants;
import io.stargate.sgv2.jsonapi.config.feature.ApiFeature;
import io.stargate.sgv2.jsonapi.exception.APIException;
import io.stargate.sgv2.jsonapi.exception.SchemaException;
import io.stargate.sgv2.jsonapi.service.operation.Operation;
import io.stargate.sgv2.jsonapi.service.operation.collections.CreateCollectionOperation;
import io.stargate.sgv2.jsonapi.service.operation.collections.CreateJsonIndexCollectionOperation;
import io.stargate.sgv2.jsonapi.service.projection.IndexingProjector;
import io.stargate.sgv2.jsonapi.service.reranking.configuration.RerankingProvidersConfig;
import io.stargate.sgv2.jsonapi.service.schema.EmbeddingSourceModel;
import io.stargate.sgv2.jsonapi.service.schema.KeyspaceSchemaObject;
import io.stargate.sgv2.jsonapi.service.schema.SimilarityFunction;
import io.stargate.sgv2.jsonapi.service.schema.collections.CollectionLexicalDef;
import io.stargate.sgv2.jsonapi.service.schema.collections.CollectionRerankDef;
import io.stargate.sgv2.jsonapi.service.schema.collections.JsonIndexCollectionSchema;
import io.stargate.sgv2.jsonapi.service.schema.naming.NamingRules;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

/**
 * Resolves the {@link CreateCollectionCommand } command into a {@link CreateCollectionOperation}
 */
@ApplicationScoped
public class CreateCollectionCommandResolver implements CommandResolver<CreateCollectionCommand> {

  private final ObjectMapper objectMapper;
  private final DocumentLimitsConfig documentLimitsConfig;
  private final DatabaseLimitsConfig dbLimitsConfig;
  private final OperationsConfig operationsConfig;
  private final VectorizeConfigValidator validateVectorize;
  private final RerankingProvidersConfig rerankingProvidersConfig;

  @Inject
  public CreateCollectionCommandResolver(
      DocumentLimitsConfig documentLimitsConfig,
      DatabaseLimitsConfig dbLimitsConfig,
      OperationsConfig operationsConfig,
      VectorizeConfigValidator validateVectorize,
      RerankingProvidersConfig rerankingProvidersConfig,
      ObjectMapper objectMapper) {
    this.documentLimitsConfig = documentLimitsConfig;
    this.dbLimitsConfig = dbLimitsConfig;
    this.operationsConfig = operationsConfig;
    this.validateVectorize = validateVectorize;
    this.rerankingProvidersConfig = rerankingProvidersConfig;
    this.objectMapper = objectMapper;
  }

  @Override
  public Class<CreateCollectionCommand> getCommandClass() {
    return CreateCollectionCommand.class;
  }

  @Override
  public Operation resolveKeyspaceCommand(
      CommandContext<KeyspaceSchemaObject> context, CreateCollectionCommand command) {

    var collectionName =
        cqlIdentifierFromUserInput(NamingRules.COLLECTION.checkRule(command.name()));

    // for these config options we only have the public API sided *Desc classes
    // no different internal representation
    var docIdDesc =
        getOrDefault(command.options(), CreateCollectionCommand.Options::idConfig, null);

    var vectorSearchDesc =
        getOrDefault(command.options(), CreateCollectionCommand.Options::vector, null);
    if (vectorSearchDesc != null) {
      vectorSearchDesc = validateVectorOptions(vectorSearchDesc);
    }

    var indexingDesc =
        getOrDefault(command.options(), CreateCollectionCommand.Options::indexing, null);
    if (indexingDesc != null) {
      indexingDesc.validate();
    }

    // for these config options we have a *Def internal representation that we build from the
    // public API sided *Desc classes
    var lexicalDef =
        CollectionLexicalDef.fromApiDesc(
            objectMapper,
            getOrDefault(command.options(), CreateCollectionCommand.Options::lexical, null),
            context.versionedSchema().lexicalDef());

    var rerankDef =
        CollectionRerankDef.fromApiDesc(
            getOrDefault(command.options(), CreateCollectionCommand.Options::rerank, null),
            rerankingProvidersConfig,
            context.versionedSchema().rerankDef());

    if (context.apiFeatures().isFeatureEnabled(ApiFeature.JSON_INDEX)) {
      return resolveJsonIndexCollection(
          context, command, collectionName, docIdDesc, vectorSearchDesc, indexingDesc);
    }

    if (getOrDefault(command.options(), CreateCollectionCommand.Options::sort, null) != null) {
      throw SchemaException.Code.INVALID_CREATE_COLLECTION_OPTIONS.get(
          "message", "'sort' is supported by JSON index collections only");
    }

    return new CreateCollectionOperation(
        context,
        dbLimitsConfig,
        context.cqlSessionCache(),
        collectionName,
        operationsConfig.databaseConfig().ddlDelayMillis(),
        operationsConfig.tooManyIndexesRollbackEnabled(),
        docIdDesc,
        indexingDesc,
        vectorSearchDesc,
        lexicalDef,
        rerankDef);
  }

  /** The rules of the index for its sort paths: it would refuse them after the table is created. */
  private static void checkSortPaths(List<String> paths) {
    if (paths.size() > JsonIndexCollectionSchema.MAX_SORT_PATHS) {
      throw SchemaException.Code.INVALID_CREATE_COLLECTION_OPTIONS.get(
          "message",
          "'sort.paths' has %d paths, at most %d are supported"
              .formatted(paths.size(), JsonIndexCollectionSchema.MAX_SORT_PATHS));
    }
    for (String path : paths) {
      String problem = null;
      if (path == null || path.isBlank() || !path.equals(path.trim()) || path.contains(",")) {
        problem = "is not a path";
      } else if (DocumentConstants.Fields.DOC_ID.equals(path)) {
        problem = "is always a sort path, it is not to be listed";
      } else if (path.startsWith("$")) {
        problem = "is not a field of the documents";
      } else if (Arrays.stream(path.split("\\.")).anyMatch(s -> s.matches("\\d+"))) {
        problem = "has an array index, which the index does not sort on";
      } else if (Collections.frequency(paths, path) > 1) {
        problem = "is listed more than once";
      }
      if (problem != null) {
        throw SchemaException.Code.INVALID_CREATE_COLLECTION_OPTIONS.get(
            "message", "'sort.paths': '%s' %s".formatted(path, problem));
      }
    }
  }

  /**
   * A collection on the JSON index backend. Vector search, lexical search and reranking are not
   * available on it yet: asking for one is an error, and the last two are stored as disabled.
   */
  private Operation resolveJsonIndexCollection(
      CommandContext<KeyspaceSchemaObject> context,
      CreateCollectionCommand command,
      CqlIdentifier collectionName,
      CreateCollectionCommand.Options.DocIdDesc docIdDesc,
      CreateCollectionCommand.Options.VectorSearchDesc vectorSearchDesc,
      CreateCollectionCommand.Options.IndexingDesc indexingDesc) {

    var lexicalDesc =
        getOrDefault(command.options(), CreateCollectionCommand.Options::lexical, null);
    var rerankDesc = getOrDefault(command.options(), CreateCollectionCommand.Options::rerank, null);
    if (vectorSearchDesc != null
        || (lexicalDesc != null && Boolean.TRUE.equals(lexicalDesc.enabled()))
        || (rerankDesc != null && Boolean.TRUE.equals(rerankDesc.enabled()))) {
      throw SchemaException.Code.INVALID_CREATE_COLLECTION_OPTIONS.get(
          "message",
          "'vector', 'lexical' and 'rerank' are not supported by JSON index collections");
    }
    var sortDesc = getOrDefault(command.options(), CreateCollectionCommand.Options::sort, null);
    List<String> sortPaths =
        sortDesc != null && sortDesc.paths() != null
            ? sortDesc.paths()
            : operationsConfig.jsonIndexDefaultSortPaths().orElse(List.of());
    if (indexingDesc != null) {
      // the index refuses a sort path that it does not index
      var indexing =
          IndexingProjector.createForIndexing(
              indexingDesc.allow() == null ? null : new HashSet<>(indexingDesc.allow()),
              indexingDesc.deny() == null ? null : new HashSet<>(indexingDesc.deny()));
      if (sortDesc != null && sortDesc.paths() != null) {
        for (String path : sortPaths) {
          if (!indexing.isPathIncluded(path)) {
            throw SchemaException.Code.INVALID_CREATE_COLLECTION_OPTIONS.get(
                "message",
                "'sort.paths': '%s' is not indexed, by the 'indexing' of the collection"
                    .formatted(path));
          }
        }
      } else {
        // the default sort paths are for the collections that index them
        sortPaths = sortPaths.stream().filter(indexing::isPathIncluded).toList();
      }
    }
    checkSortPaths(sortPaths);

    var disabledLexical =
        CollectionLexicalDef.fromApiDesc(
            objectMapper,
            new CreateCollectionCommand.Options.LexicalDesc(false, null),
            context.versionedSchema().lexicalDef());
    var disabledRerank =
        CollectionRerankDef.fromApiDesc(
            new CreateCollectionCommand.Options.RerankDesc(false, null),
            rerankingProvidersConfig,
            context.versionedSchema().rerankDef());

    return new CreateJsonIndexCollectionOperation(
        sortPaths,
        sortDesc != null && sortDesc.paths() != null,
        new CreateCollectionOperation(
            context,
            dbLimitsConfig,
            context.cqlSessionCache(),
            collectionName,
            operationsConfig.databaseConfig().ddlDelayMillis(),
            operationsConfig.tooManyIndexesRollbackEnabled(),
            docIdDesc,
            indexingDesc,
            null,
            disabledLexical,
            disabledRerank));
  }

  /**
   * Validates the vector search options provided in a create collection command. It checks if
   * vector search is enabled globally, and validates the specific vectorization service
   * configuration provided by the user. It also ensures the specified vector dimension complies
   * with config limits.
   *
   * @param vector The vector search configuration provided by the user in the create collection
   *     command.
   * @return The validated and potentially modified (adding default vector dimension) vector search
   *     configuration.
   * @throws APIException If vector search is disabled globally or the user configuration is
   *     invalid.
   */
  @VisibleForTesting
  public CreateCollectionCommand.Options.VectorSearchDesc validateVectorOptions(
      CreateCollectionCommand.Options.VectorSearchDesc vector) {

    if (vector.vectorizeConfig() != null && !operationsConfig.vectorizeEnabled()) {
      throw SchemaException.Code.VECTORIZE_FEATURE_NOT_AVAILABLE.get();
    }

    Integer vectorDimension = vector.dimension();
    VectorizeConfig service = vector.vectorizeConfig();
    String sourceModel = vector.sourceModel();
    String metric = vector.metric();

    // decide sourceModel and metric value
    if (sourceModel != null) {
      if (metric == null) {
        // (1) sourceModel is provided but metric is not - set metric to cosine or dot_product based
        // on the map
        // TODO: HAZEL this says ^^ "cosine or dot_product based on the map" but this is just the
        // default for model
        final String sourceModelFromUser = sourceModel;
        metric =
            EmbeddingSourceModel.fromApiNameOrDefault(sourceModelFromUser)
                .orElseThrow(
                    () -> EmbeddingSourceModel.getUnknownSourceModelException(sourceModelFromUser))
                .similarityFunction()
                .apiName();
      }
      // (2) both sourceModel and metric are provided - do nothing
    } else {
      if (metric != null) {
        // (3) sourceModel is not provided but metric is - set sourceModel to 'other'
        sourceModel = EmbeddingSourceModel.OTHER.cqlName();
      } else {
        // (4) both sourceModel and metric are not provided - set sourceModel to 'other' and metric
        // to 'cosine'
        sourceModel = EmbeddingSourceModel.DEFAULT.cqlName();
        metric = SimilarityFunction.DEFAULT.cqlIndexingFunction();
      }
    }

    if (service != null) {
      // Validate service configuration and auto populate vector dimension.
      vectorDimension = validateVectorize.validateService(service, vectorDimension);
      vector =
          new CreateCollectionCommand.Options.VectorSearchDesc(
              vectorDimension, metric, sourceModel, vector.vectorizeConfig());
    } else {
      // Ensure vector dimension is provided when service configuration is absent.
      if (vectorDimension == null) {
        throw SchemaException.Code.INVALID_CREATE_COLLECTION_OPTIONS.get(
            "message", "The 'dimension' can not be null if 'service' is not provided");
      }
      if (vectorDimension > documentLimitsConfig.maxVectorEmbeddingLength()) {
        throw SchemaException.Code.VECTOR_SEARCH_TOO_BIG_VALUE.get(
            Map.of(
                "length",
                String.valueOf(vectorDimension),
                "maxLength",
                String.valueOf(documentLimitsConfig.maxVectorEmbeddingLength())));
      }
      vector =
          new CreateCollectionCommand.Options.VectorSearchDesc(
              vectorDimension, metric, sourceModel, null);
    }
    return vector;
  }
}
