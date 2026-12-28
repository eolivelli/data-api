package io.stargate.sgv2.jsonapi.service.operation.collections;

import com.datastax.oss.driver.api.core.cql.AsyncResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.fasterxml.jackson.core.JacksonException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.collect.MinMaxPriorityQueue;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.api.model.command.CommandContext;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.model.command.clause.filter.ComparisonExpression;
import io.stargate.sgv2.jsonapi.api.model.command.clause.filter.FilterClause;
import io.stargate.sgv2.jsonapi.api.model.command.clause.filter.FilterOperation;
import io.stargate.sgv2.jsonapi.api.model.command.clause.filter.ValueComparisonOperator;
import io.stargate.sgv2.jsonapi.api.model.command.clause.sort.SortClause;
import io.stargate.sgv2.jsonapi.api.model.command.clause.update.SetOperation;
import io.stargate.sgv2.jsonapi.api.request.RequestContext;
import io.stargate.sgv2.jsonapi.config.OperationsConfig;
import io.stargate.sgv2.jsonapi.config.constants.DocumentConstants;
import io.stargate.sgv2.jsonapi.exception.SortException;
import io.stargate.sgv2.jsonapi.service.cqldriver.executor.QueryExecutor;
import io.stargate.sgv2.jsonapi.service.operation.ReadOperationPage;
import io.stargate.sgv2.jsonapi.service.operation.filters.collection.IDCollectionFilter;
import io.stargate.sgv2.jsonapi.service.projection.DocumentProjector;
import io.stargate.sgv2.jsonapi.service.schema.collections.CollectionSchemaObject;
import io.stargate.sgv2.jsonapi.service.shredding.collections.DocumentId;
import io.stargate.sgv2.jsonapi.util.JsonUtil;
import io.stargate.sgv2.jsonapi.util.PathMatchLocator;
import io.stargate.sgv2.jsonapi.util.SortClauseUtil;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Finds documents of a collection of the JSON index backend: the filter goes to the index in an
 * {@code expr}, a condition on {@code _id} to the partition key.
 *
 * <p>A sort runs in the index when {@code sortInIndex} is set and every path of the sort is a sort
 * path of the collection or {@code _id}. Otherwise it is done here, in memory, over all the
 * documents that match, up to {@code maxSortReadLimit}, as for a super shredding collection.
 *
 * @param orderBy null for an unsorted read
 * @param waitForRefresh the read is the first step of a write by filter: it must see the writes
 *     acknowledged before it
 * @param sortInIndex whether a sort may run in the index
 * @param sortTiesById whether a sort in the index has equal documents in the order of their ids
 */
public record JsonIndexFindOperation(
    CommandContext<CollectionSchemaObject> commandContext,
    FilterClause filterClause,
    DocumentProjector projection,
    String pageState,
    int limit,
    int pageSize,
    CollectionReadType readType,
    ObjectMapper objectMapper,
    List<FindCollectionOperation.OrderBy> orderBy,
    int skip,
    int maxSortReadLimit,
    boolean singleResponse,
    boolean includeSortVector,
    boolean waitForRefresh,
    boolean sortInIndex,
    boolean sortTiesById)
    implements CollectionReadOperation, CollectionDocumentFinder {

  private static final Logger LOGGER = LoggerFactory.getLogger(JsonIndexFindOperation.class);

  public static JsonIndexFindOperation unsorted(
      CommandContext<CollectionSchemaObject> commandContext,
      FilterClause filterClause,
      DocumentProjector projection,
      String pageState,
      int limit,
      int pageSize,
      CollectionReadType readType,
      ObjectMapper objectMapper,
      boolean singleResponse) {
    return new JsonIndexFindOperation(
        commandContext,
        filterClause,
        projection,
        pageState,
        limit,
        pageSize,
        readType,
        objectMapper,
        null,
        0,
        0,
        singleResponse,
        false,
        false,
        false,
        true);
  }

  public static JsonIndexFindOperation sorted(
      CommandContext<CollectionSchemaObject> commandContext,
      FilterClause filterClause,
      DocumentProjector projection,
      int limit,
      int pageSize,
      ObjectMapper objectMapper,
      List<FindCollectionOperation.OrderBy> orderBy,
      int skip,
      int maxSortReadLimit,
      boolean singleResponse,
      boolean sortInIndex,
      boolean sortTiesById) {
    return new JsonIndexFindOperation(
        commandContext,
        filterClause,
        projection,
        null,
        limit,
        pageSize,
        CollectionReadType.SORTED_DOCUMENT,
        objectMapper,
        orderBy,
        skip,
        maxSortReadLimit,
        singleResponse,
        false,
        false,
        sortInIndex,
        sortTiesById);
  }

  /**
   * The finder of the commands that work on one document: the first that matches, in the order of
   * the sort when there is one.
   */
  public static JsonIndexFindOperation single(
      CommandContext<CollectionSchemaObject> commandContext,
      FilterClause filterClause,
      SortClause sortClause,
      DocumentProjector projection,
      CollectionReadType readType,
      ObjectMapper objectMapper,
      OperationsConfig operationsConfig) {
    checkSort(sortClause);
    if (sortClause != null) {
      // the index has every path, the API keeps the `indexing` option of the collection
      sortClause.validate(commandContext.schemaObject());
    }
    List<FindCollectionOperation.OrderBy> orderBy = SortClauseUtil.resolveOrderBy(sortClause);
    if (orderBy != null) {
      return sorted(
          commandContext,
          filterClause,
          projection,
          1,
          operationsConfig.defaultSortPageSize(),
          objectMapper,
          orderBy,
          0,
          operationsConfig.maxDocumentSortCount(),
          true,
          operationsConfig.jsonIndexSortInIndex(),
          operationsConfig.jsonIndexSortTiesById());
    }
    return unsorted(
        commandContext, filterClause, projection, null, 1, 1, readType, objectMapper, true);
  }

  /** The same read, asking the index to wait until it has the writes acknowledged before. */
  public JsonIndexFindOperation waitingForRefresh(boolean waitForRefresh) {
    return new JsonIndexFindOperation(
        commandContext,
        filterClause,
        projection,
        pageState,
        limit,
        pageSize,
        readType,
        objectMapper,
        orderBy,
        skip,
        maxSortReadLimit,
        singleResponse,
        includeSortVector,
        waitForRefresh,
        sortInIndex,
        sortTiesById);
  }

  /** The sorts that need an index this backend does not have yet. */
  public static void checkSort(SortClause sortClause) {
    if (sortClause != null
        && (sortClause.hasVsearchClause() || sortClause.lexicalSortExpression() != null)) {
      throw SortException.Code.SORT_CLAUSE_INVALID.get(
          Map.of(
              "problem", "vector and lexical sorts are not supported by JSON index collections"));
    }
  }

  @Override
  public Uni<Supplier<CommandResult>> execute(
      RequestContext requestContext, QueryExecutor queryExecutor) {
    return getDocuments(requestContext, queryExecutor, pageState(), null)
        .map(
            docs -> {
              commandContext
                  .jsonProcessingMetricsReporter()
                  .reportJsonReadDocsMetrics(
                      commandContext.requestContext().tenant(),
                      commandContext.commandName(),
                      docs.docs().size());
              return new ReadOperationPage(
                  docs.docs(), singleResponse, docs.pageState(), includeSortVector, null);
            });
  }

  @Override
  public Uni<FindResponse> getDocuments(
      RequestContext requestContext,
      QueryExecutor queryExecutor,
      String pageState,
      IDCollectionFilter additionalIdFilter) {

    var translation = JsonIndexFilterTranslator.translate(filterClause);
    List<DocumentId> ids =
        additionalIdFilter != null
            ? List.of(additionalIdFilter.getSingularDocumentId())
            : translation.ids();
    if (translation.matchesNothing() || (ids != null && ids.isEmpty())) {
      return Uni.createFrom().item(new FindResponse(List.of(), null));
    }

    boolean sorted = orderBy != null;
    boolean readDocument = readType != CollectionReadType.KEY;
    String columns =
        readDocument ? JsonIndexStatements.DOCUMENT_COLUMNS : JsonIndexStatements.KEY_COLUMNS;

    if (sorted && ids == null && sortsInIndex()) {
      var sortedStatement =
          JsonIndexStatements.selectSorted(
              commandContext.schemaObject(),
              columns,
              translation.filter(),
              orderBy,
              skip,
              limit,
              sortTiesById,
              waitForRefresh);
      // one page with every row of the statement; a sort has no next page in the Data API
      return JsonIndexRetries.retryingSorted(
              () ->
                  findDocument(
                      requestContext,
                      queryExecutor,
                      List.of(sortedStatement),
                      null,
                      limit,
                      readDocument,
                      objectMapper,
                      projection,
                      limit,
                      false,
                      commandContext.requestContext().tenant(),
                      commandContext.commandName(),
                      commandContext.jsonProcessingMetricsReporter()))
          .map(found -> new FindResponse(found.docs(), null))
          // a path index that is building, or dropped since the schema was read, or a filter the
          // index cannot decide for too many documents: sort in memory
          .onFailure(JsonIndexFindOperation::sortsInMemoryInstead)
          .invoke(
              failure ->
                  LOGGER.debug(
                      "Sort in the JSON index refused, sorting in memory: {}",
                      failure.getMessage()))
          .onFailure(JsonIndexFindOperation::sortsInMemoryInstead)
          .recoverWithUni(
              () ->
                  findInMemory(
                      requestContext,
                      queryExecutor,
                      pageState,
                      columns,
                      ids,
                      translation.filter()));
    }

    return findInMemory(
        requestContext, queryExecutor, pageState, columns, ids, translation.filter());
  }

  private static boolean sortsInMemoryInstead(Throwable failure) {
    return JsonIndexRetries.isBuilding(failure)
        || JsonIndexRetries.isNotSortPath(failure)
        || JsonIndexRetries.isSortWithTooManyUndecided(failure);
  }

  /** The read that does not sort in the index: unsorted, or sorted in memory. */
  private Uni<FindResponse> findInMemory(
      RequestContext requestContext,
      QueryExecutor queryExecutor,
      String pageState,
      String columns,
      List<DocumentId> ids,
      ObjectNode filter) {

    boolean sorted = orderBy != null;
    boolean readDocument = readType != CollectionReadType.KEY;

    var statement =
        JsonIndexStatements.select(
            commandContext.schemaObject(),
            columns,
            ids,
            filter,
            sorted ? maxSortReadLimit : limit,
            waitForRefresh);

    if (sorted) {
      return JsonIndexRetries.retrying(() -> findSorted(requestContext, queryExecutor, statement));
    }
    return JsonIndexRetries.retrying(
        () ->
            findDocument(
                requestContext,
                queryExecutor,
                List.of(statement),
                pageState,
                pageSize,
                readDocument,
                objectMapper,
                projection,
                limit,
                false,
                commandContext.requestContext().tenant(),
                commandContext.commandName(),
                commandContext.jsonProcessingMetricsReporter()));
  }

  /** Whether the index can run this sort: its paths, and the rows it has to read. */
  private boolean sortsInIndex() {
    if (!sortInIndex || limit < 1 || skip + limit > JsonIndexStatements.MAX_SORTED_ROWS) {
      return false;
    }
    List<String> sortPaths = commandContext.schemaObject().jsonIndexSortPaths();
    return orderBy.stream()
        .allMatch(
            order ->
                DocumentConstants.Fields.DOC_ID.equals(order.column())
                    || sortPaths.contains(order.column()));
  }

  /**
   * Reads every matching document, page by page, and keeps the {@code skip + limit} first ones of
   * the order. The values to sort on are taken from the documents.
   */
  private Uni<FindResponse> findSorted(
      RequestContext requestContext, QueryExecutor queryExecutor, SimpleStatement statement) {

    var read = new AtomicInteger();
    var comparator = new ChainedComparator(orderBy, objectMapper);

    return Multi.createBy()
        .repeating()
        .uni(
            () -> new AtomicReference<String>(null),
            state ->
                queryExecutor
                    .executeRead(
                        requestContext, statement, Optional.ofNullable(state.get()), pageSize)
                    .onItem()
                    .invoke(rows -> state.set(pagingState(rows))))
        .whilst(AsyncResultSet::hasMorePages)
        .collect()
        .in(
            () ->
                MinMaxPriorityQueue.orderedBy(comparator)
                    .maximumSize(Math.max(1, skip + limit))
                    .<ReadDocument>create(),
            (best, rows) -> {
              if (read.addAndGet(rows.remaining()) >= maxSortReadLimit) {
                throw SortException.Code.OVERLOADED_SORT_ROW_LIMIT.get(
                    Map.of("maxLimit", String.valueOf(maxSortReadLimit), "unit", "document"));
              }
              for (Row row : rows.currentPage()) {
                best.add(sortableDocument(row));
              }
            })
        .map(
            best -> {
              List<ReadDocument> page = new ArrayList<>(limit);
              for (int i = 0; i < skip + limit && !best.isEmpty(); i++) {
                ReadDocument document = best.poll();
                if (i >= skip) {
                  projection.applyProjection(document.get());
                  page.add(document);
                }
              }
              return new FindResponse(page, null);
            });
  }

  private ReadDocument sortableDocument(Row row) {
    String json = row.getString(2);
    commandContext
        .jsonProcessingMetricsReporter()
        .reportJsonReadBytesMetrics(
            commandContext.requestContext().tenant(), commandContext.commandName(), json.length());
    JsonNode document;
    try {
      document = objectMapper.readTree(json);
    } catch (JacksonException e) {
      throw CollectionReadOperation.parsingExceptionToApiException(e);
    }
    List<JsonNode> sortValues = new ArrayList<>(orderBy.size());
    for (FindCollectionOperation.OrderBy order : orderBy) {
      sortValues.add(sortValue(document, order.column()));
    }
    return ReadDocument.from(
        getDocumentId(row.getTupleValue(0)), row.getUuid(1), () -> document, sortValues);
  }

  /** The value at the path, in the form that {@code JsonNodeComparator} orders. */
  private JsonNode sortValue(JsonNode document, String path) {
    JsonNode value = PathMatchLocator.forPath(path).findValueIn(document);
    if (value.isObject() && value.size() == 1) {
      Date date = JsonUtil.tryExtractEJsonDate(value);
      if (date != null) {
        return objectMapper.getNodeFactory().pojoNode(date);
      }
      // $uuid and $objectId are strings for a sort, as in the shredded columns
      JsonNode extended = value.elements().next();
      if (extended.isTextual() && JsonUtil.findJsonExtensionType(value) != null) {
        return extended;
      }
    }
    return value;
  }

  private static String pagingState(AsyncResultSet rows) {
    return rows.hasMorePages()
        ? Base64.getEncoder().encodeToString(rows.getExecutionInfo().getPagingState().array())
        : null;
  }

  /** As for a super shredding collection: the equalities at the root of the filter. */
  @Override
  public ReadDocument getNewDocument() {
    ObjectNode root = objectMapper.createObjectNode();
    DocumentId documentId = null;
    if (filterClause != null) {
      for (ComparisonExpression comparison :
          filterClause.logicalExpression().comparisonExpressions) {
        for (FilterOperation<?> operation : comparison.getFilterOperations()) {
          if (operation.operator() != ValueComparisonOperator.EQ) {
            continue;
          }
          Object value = operation.operand().value();
          JsonNode node;
          if (value instanceof DocumentId id) {
            documentId = id;
            node = id.asJson(objectMapper.getNodeFactory());
          } else {
            node = JsonIndexFilterTranslator.literal(value);
          }
          SetOperation.constructSet(comparison.getPath(), node, true).updateDocument(root);
        }
      }
    }
    return ReadDocument.from(documentId, null, root);
  }
}
