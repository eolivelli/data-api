package io.stargate.sgv2.jsonapi.service.operation.collections;

import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.api.model.command.CommandContext;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.model.command.clause.filter.FilterClause;
import io.stargate.sgv2.jsonapi.api.request.RequestContext;
import io.stargate.sgv2.jsonapi.service.cqldriver.executor.QueryExecutor;
import io.stargate.sgv2.jsonapi.service.schema.collections.CollectionSchemaObject;
import java.util.function.Supplier;

/**
 * Counts the documents of a collection of the JSON index backend that match a filter: with the
 * count of the index, or by reading their keys. In both cases one more than the limit, to know that
 * there are more. {@code count(*)} is not used: on the index it fails beyond a bound instead of
 * answering.
 *
 * <p>The count of the index reads no row: it can count more than the keys where the index is less
 * exact than the filter (equality on a very long string). It takes no restriction on the key, a
 * filter on {@code _id} counts by key.
 *
 * @param limit the largest count to report; -1 counts every document
 * @param waitForRefresh whether the index waits until it has the writes acknowledged before
 * @param countInIndex whether to use the count of the index
 */
public record JsonIndexCountOperation(
    CommandContext<CollectionSchemaObject> commandContext,
    FilterClause filterClause,
    int pageSize,
    int limit,
    boolean waitForRefresh,
    boolean countInIndex)
    implements CollectionReadOperation {

  @Override
  public Uni<Supplier<CommandResult>> execute(
      RequestContext requestContext, QueryExecutor queryExecutor) {

    var translation = JsonIndexFilterTranslator.translate(filterClause);
    if (translation.matchesNothing()) {
      return Uni.createFrom().<Supplier<CommandResult>>item(() -> new CountOperationPage(0, false));
    }
    if (countInIndex && translation.ids() == null) {
      var count =
          JsonIndexStatements.count(
              commandContext.schemaObject(),
              translation.filter(),
              limit < 0 ? -1 : limit + 1,
              waitForRefresh);
      return JsonIndexRetries.retrying(() -> queryExecutor.executeCount(requestContext, count))
          .map(resultSet -> page(resultSet.one().getLong(0)));
    }
    var statement =
        JsonIndexStatements.select(
                commandContext.schemaObject(),
                "key",
                translation.ids(),
                translation.filter(),
                limit < 0 ? -1 : limit + 1,
                waitForRefresh)
            .setPageSize(pageSize);

    return JsonIndexRetries.retrying(
            () -> countDocumentsByKey(requestContext, queryExecutor, statement))
        .map(counted -> page(counted.count()));
  }

  private Supplier<CommandResult> page(long counted) {
    boolean moreData = limit >= 0 && counted > limit;
    return new CountOperationPage(moreData ? limit : counted, moreData);
  }
}
