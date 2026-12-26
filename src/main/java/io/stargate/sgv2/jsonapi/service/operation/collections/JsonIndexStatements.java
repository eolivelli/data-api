package io.stargate.sgv2.jsonapi.service.operation.collections;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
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

  /** The JSON of an index expression with this filter. */
  static String expression(ObjectNode filter, boolean waitForRefresh) {
    ObjectNode expression = JsonNodeFactory.instance.objectNode();
    expression.set("filter", filter);
    if (waitForRefresh) {
      expression.put("refresh", "wait_for");
    }
    String json = expression.toString();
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
