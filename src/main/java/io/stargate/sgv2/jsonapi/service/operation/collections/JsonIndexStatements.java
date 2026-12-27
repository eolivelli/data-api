package io.stargate.sgv2.jsonapi.service.operation.collections;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.stargate.sgv2.jsonapi.config.constants.DocumentConstants;
import io.stargate.sgv2.jsonapi.exception.FilterException;
import io.stargate.sgv2.jsonapi.service.cqldriver.serializer.CQLBindValues;
import io.stargate.sgv2.jsonapi.service.schema.collections.CollectionSchemaObject;
import io.stargate.sgv2.jsonapi.service.schema.collections.JsonIndexCollectionSchema;
import io.stargate.sgv2.jsonapi.service.shredding.collections.DocumentId;
import io.stargate.sgv2.jsonapi.service.shredding.collections.WritableShreddedDocument;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** The CQL of a collection of the JSON index backend. */
public final class JsonIndexStatements {

  /**
   * An expression travels between nodes as a value of at most 65,535 bytes, a prefix of the index
   * included: the index documents about 65,000 as usable.
   */
  static final int MAX_EXPRESSION_BYTES = 65_000;

  static final String KEY_COLUMNS = "key, tx_id";
  static final String DOCUMENT_COLUMNS = "key, tx_id, doc_json";

  private JsonIndexStatements() {}

  private static String table(CollectionSchemaObject schema) {
    return schema.identifier().keyspace().asCql(false)
        + "."
        + schema.identifier().table().asCql(false);
  }

  /**
   * @param columns what to select
   * @param ids documents to read by key, null for no restriction on the key; never empty
   * @param filter filter of the index expression, null for none
   * @param limit rows to return, a negative number for no limit
   * @param waitForRefresh whether the index waits until it has the writes acknowledged before
   */
  public static SimpleStatement select(
      CollectionSchemaObject schema,
      String columns,
      List<DocumentId> ids,
      ObjectNode filter,
      int limit,
      boolean waitForRefresh) {

    var cql = new StringBuilder("SELECT ").append(columns).append(" FROM ").append(table(schema));
    List<Object> values = new ArrayList<>();
    String separator = " WHERE ";

    if (ids != null) {
      cql.append(separator).append("key");
      if (ids.size() == 1) {
        cql.append(" = ?");
      } else {
        cql.append(" IN (").append("?, ".repeat(ids.size() - 1)).append("?)");
      }
      ids.forEach(id -> values.add(CQLBindValues.getDocumentIdValue(id)));
      separator = " AND ";
    }
    if (filter != null) {
      cql.append(separator)
          .append("expr(")
          .append(JsonIndexCollectionSchema.indexName(schema.identifier().table()).asCql(false))
          .append(", ?)");
      values.add(expression(filter, waitForRefresh));
    }
    if (limit >= 0) {
      cql.append(" LIMIT ").append(limit);
    }
    return SimpleStatement.newInstance(cql.toString(), values.toArray());
  }

  /**
   * A query that fails until the index of the collection serves: after its creation, and after a
   * truncate. Nothing else tells it. A write that arrives before leaves the index building for
   * good, so the commands that create or empty a collection wait for this query to succeed.
   */
  public static SimpleStatement probe(CqlIdentifier keyspace, CqlIdentifier table) {
    return SimpleStatement.newInstance(
        "SELECT key FROM %s.%s WHERE expr(%s, '{}') LIMIT 1"
            .formatted(
                keyspace.asCql(false),
                table.asCql(false),
                JsonIndexCollectionSchema.indexName(table).asCql(false)));
  }

  /**
   * The most rows a sorted statement reads in the index, the ones skipped included
   * (search_max_limit of the node).
   */
  static final int MAX_SORTED_ROWS = 10_000;

  /**
   * A read in the order of the index: the {@code limit} first documents after {@code skip}. The
   * index accepts no restriction on the key beside it.
   *
   * @param filter filter of the index expression, null for every document
   * @param orderBy sort paths of the index, or {@code _id}
   * @param tiesById whether documents with equal sort values come in the order of their ids
   * @param waitForRefresh whether the index waits until it has the writes acknowledged before
   */
  public static SimpleStatement selectSorted(
      CollectionSchemaObject schema,
      String columns,
      ObjectNode filter,
      List<FindCollectionOperation.OrderBy> orderBy,
      int skip,
      int limit,
      boolean tiesById,
      boolean waitForRefresh) {
    return SimpleStatement.newInstance(
        "SELECT %s FROM %s WHERE expr(%s, ?) LIMIT %d"
            .formatted(
                columns,
                table(schema),
                JsonIndexCollectionSchema.indexName(schema.identifier().table()).asCql(false),
                limit),
        sortedExpression(filter, orderBy, skip, tiesById, waitForRefresh));
  }

  /** The JSON of an index expression with a sort. */
  static String sortedExpression(
      ObjectNode filter,
      List<FindCollectionOperation.OrderBy> orderBy,
      int skip,
      boolean tiesById,
      boolean waitForRefresh) {
    ObjectNode expression = JsonNodeFactory.instance.objectNode();
    if (filter != null) {
      expression.set("filter", filter);
    }
    ObjectNode sort = expression.putObject("sort");
    orderBy.forEach(order -> sort.put(order.column(), order.ascending() ? 1 : -1));
    // equal documents in the order of their ids, as the sort in memory has them: the index has them
    // in the order of their tokens
    if (tiesById && !sort.has(DocumentConstants.Fields.DOC_ID)) {
      sort.put(DocumentConstants.Fields.DOC_ID, 1);
    }
    if (skip > 0) {
      expression.put("skip", skip);
    }
    if (waitForRefresh) {
      expression.put("refresh", "wait_for");
    }
    return checkSize(expression.toString());
  }

  /**
   * The count of the index: one row with one bigint. It comes from the index alone, no row is read,
   * so it can count more than a read finds where the index is less exact than the filter. The index
   * accepts no restriction on the key beside it.
   *
   * @param filter filter of the index expression, null for every document
   * @param maxCount the count at which the index stops, a negative number for none
   * @param waitForRefresh whether the index waits until it has the writes acknowledged before
   */
  public static SimpleStatement count(
      CollectionSchemaObject schema, ObjectNode filter, int maxCount, boolean waitForRefresh) {
    return SimpleStatement.newInstance(
        "SELECT json_index_count(doc_json) FROM %s WHERE expr(%s, ?)"
            .formatted(
                table(schema),
                JsonIndexCollectionSchema.indexName(schema.identifier().table()).asCql(false)),
        countExpression(filter, maxCount, waitForRefresh));
  }

  /** The JSON of an index expression of a count. */
  static String countExpression(ObjectNode filter, int maxCount, boolean waitForRefresh) {
    ObjectNode expression = JsonNodeFactory.instance.objectNode();
    if (filter != null) {
      expression.set("filter", filter);
    }
    if (maxCount >= 0) {
      expression.put("max_count", maxCount);
    }
    if (waitForRefresh) {
      expression.put("refresh", "wait_for");
    }
    return checkSize(expression.toString());
  }

  /** The JSON of an index expression with this filter. */
  static String expression(ObjectNode filter, boolean waitForRefresh) {
    ObjectNode expression = JsonNodeFactory.instance.objectNode();
    expression.set("filter", filter);
    if (waitForRefresh) {
      expression.put("refresh", "wait_for");
    }
    return checkSize(expression.toString());
  }

  private static String checkSize(String json) {
    int bytes = json.getBytes(StandardCharsets.UTF_8).length;
    if (bytes > MAX_EXPRESSION_BYTES) {
      throw FilterException.Code.FILTER_INVALID_EXPRESSION.get(
          Map.of(
              "message",
              "filter is too large for a JSON index collection: %d bytes, at most %d"
                  .formatted(bytes, MAX_EXPRESSION_BYTES)));
    }
    return json;
  }

  /**
   * @param conditional false only for the offline writer, which has no conditional inserts
   */
  public static SimpleStatement insert(
      CollectionSchemaObject schema, WritableShreddedDocument doc, boolean conditional) {
    return SimpleStatement.newInstance(
        "INSERT INTO "
            + table(schema)
            + " (key, tx_id, doc_json) VALUES (?, ?, ?)"
            + (conditional ? " IF NOT EXISTS" : ""),
        CQLBindValues.getDocumentIdValue(doc.id()),
        doc.nextTxID(),
        doc.docJson());
  }

  /** The transaction id of the document read is the condition; null for an upsert. */
  public static SimpleStatement update(
      CollectionSchemaObject schema, WritableShreddedDocument doc) {
    return SimpleStatement.newInstance(
        "UPDATE " + table(schema) + " SET tx_id = now(), doc_json = ? WHERE key = ? IF tx_id = ?",
        doc.docJson(),
        CQLBindValues.getDocumentIdValue(doc.id()),
        doc.txID());
  }
}
