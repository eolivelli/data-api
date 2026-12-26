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
 * Counts the documents of a collection of the JSON index backend that match a filter, by reading
 * their keys, one more than the limit to know that there are more. {@code count(*)} is not used: on
 * the index it fails beyond a bound instead of answering.
 *
 * @param limit the largest count to report; -1 reads every key
 * @param waitForRefresh whether the index waits until it has the writes acknowledged before
 */
public record JsonIndexCountOperation(
    CommandContext<CollectionSchemaObject> commandContext,
    FilterClause filterClause,
    int pageSize,
    int limit,
    boolean waitForRefresh)
    implements CollectionReadOperation {

  @Override
  public Uni<Supplier<CommandResult>> execute(
      RequestContext requestContext, QueryExecutor queryExecutor) {

    var translation = JsonIndexFilterTranslator.translate(filterClause);
    if (translation.matchesNothing()) {
      return Uni.createFrom().<Supplier<CommandResult>>item(() -> new CountOperationPage(0, false));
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
        .map(
            counted -> {
              boolean moreData = limit >= 0 && counted.count() > limit;
              return new CountOperationPage(moreData ? limit : counted.count(), moreData);
            });
  }
}
