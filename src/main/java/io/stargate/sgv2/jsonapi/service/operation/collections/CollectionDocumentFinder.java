package io.stargate.sgv2.jsonapi.service.operation.collections;

import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.api.request.RequestContext;
import io.stargate.sgv2.jsonapi.service.cqldriver.executor.QueryExecutor;
import io.stargate.sgv2.jsonapi.service.operation.filters.collection.IDCollectionFilter;

/**
 * Finds the documents that an update or a delete works on. It hides how a collection is read, so
 * that the read-then-write operations are the same for every {@code CollectionBackend}.
 */
public interface CollectionDocumentFinder {

  /**
   * @param pageState page to read, null for the first
   * @param additionalIdFilter when not null, only this document is read, and only if it still
   *     matches the filter: used to read a document again after a failed transaction
   */
  Uni<CollectionReadOperation.FindResponse> getDocuments(
      RequestContext requestContext,
      QueryExecutor queryExecutor,
      String pageState,
      IDCollectionFilter additionalIdFilter);

  /** The document that an upsert starts from: the equalities of the filter. */
  ReadDocument getNewDocument();

  /** The page the command asked for. */
  String pageState();
}
