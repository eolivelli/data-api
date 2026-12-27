package io.stargate.sgv2.jsonapi.service.schema.collections;

import static org.assertj.core.api.Assertions.assertThat;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import io.stargate.sgv2.jsonapi.service.operation.collections.JsonIndexStatements;
import java.util.List;
import org.junit.jupiter.api.Test;

class JsonIndexCollectionSchemaTest {

  private static final CqlIdentifier KEYSPACE = CqlIdentifier.fromInternal("ks");
  private static final CqlIdentifier TABLE = CqlIdentifier.fromInternal("Docs");

  /**
   * Unquoted, the index of "Docs" would be the one of "docs": names of indexes are per keyspace.
   */
  @Test
  void namesAreQuoted() {
    assertThat(
            JsonIndexCollectionSchema.createIndex(KEYSPACE, TABLE, List.of(), null, null)
                .getQuery())
        .isEqualTo(
            "CREATE CUSTOM INDEX IF NOT EXISTS \"Docs_doc_json\" ON \"ks\".\"Docs\" (\"doc_json\") USING 'JsonIndex' WITH OPTIONS = {'id_format': 'data_api'}");
    assertThat(JsonIndexStatements.probe(KEYSPACE, TABLE).getQuery())
        .isEqualTo("SELECT key FROM \"ks\".\"Docs\" WHERE expr(\"Docs_doc_json\", '{}') LIMIT 1");
  }

  @Test
  void sortPathsAreAnOptionOfTheIndex() {
    assertThat(
            JsonIndexCollectionSchema.createIndex(
                    KEYSPACE, TABLE, List.of("age", "it's.name"), null, null)
                .getQuery())
        .endsWith("WITH OPTIONS = {'id_format': 'data_api', 'sort_paths': 'age, it''s.name'}");
  }

  @Test
  void indexingIsAnOptionOfTheIndex() {
    assertThat(
            JsonIndexCollectionSchema.createIndex(
                    KEYSPACE, TABLE, List.of(), List.of("name", "address.city"), null)
                .getQuery())
        .endsWith("{'id_format': 'data_api', 'indexed_paths': 'name, address.city'}");
    assertThat(
            JsonIndexCollectionSchema.createIndex(
                    KEYSPACE, TABLE, List.of("age"), null, List.of("a,b", " it's*", "c "))
                .getQuery())
        .endsWith(
            "{'id_format': 'data_api', 'sort_paths': 'age', 'excluded_paths': 'a&,b, & it''s&*, c& '}");
    assertThat(
            JsonIndexCollectionSchema.createIndex(KEYSPACE, TABLE, List.of(), null, List.of("*"))
                .getQuery())
        .endsWith("{'id_format': 'data_api', 'excluded_paths': '*'}");
    assertThat(JsonIndexCollectionSchema.pathList(List.of("a b. c", "x&.y .z", " ")))
        .isEqualTo("a b.& c, x&.y& .z, & ");
    // an empty list indexes everything, as none
    assertThat(
            JsonIndexCollectionSchema.createIndex(KEYSPACE, TABLE, List.of(), List.of(), List.of())
                .getQuery())
        .endsWith("{'id_format': 'data_api'}");
  }

  @Test
  void commentNamesTheBackend() {
    assertThat(
            JsonIndexCollectionSchema.commentWithBackend(
                "{\"collection\":{\"name\":\"Docs\",\"schema_version\":2,\"options\":{\"defaultId\":{\"type\":\"\"}}}}"))
        .isEqualTo(
            "{\"collection\":{\"name\":\"Docs\",\"schema_version\":2,\"options\":{\"defaultId\":{\"type\":\"\"},\"backend\":{\"type\":\"jsonIndex\"}}}}");
  }

  @Test
  void pathIndexAddsASortPath() {
    var name = JsonIndexCollectionSchema.pathIndexName(TABLE, "it's.name");
    assertThat(name.asInternal()).matches("Docs_sort_[0-9a-f]{16}");
    assertThat(JsonIndexCollectionSchema.pathIndexName(TABLE, "it's.name")).isEqualTo(name);
    assertThat(JsonIndexCollectionSchema.pathIndexName(TABLE, "its.name")).isNotEqualTo(name);

    assertThat(JsonIndexCollectionSchema.createPathIndex(KEYSPACE, TABLE, "it's.name").getQuery())
        .isEqualTo(
            "CREATE CUSTOM INDEX IF NOT EXISTS %s ON \"ks\".\"Docs\" (\"doc_json\") USING 'JsonIndex' WITH OPTIONS = {'path': 'it''s.name', 'sortable': 'true'}"
                .formatted(name.asCql(false)));
    assertThat(JsonIndexCollectionSchema.dropIndex(KEYSPACE, name).getQuery())
        .isEqualTo("DROP INDEX IF EXISTS \"ks\".%s".formatted(name.asCql(false)));
  }
}
