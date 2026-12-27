package io.stargate.sgv2.jsonapi.service.operation.collections;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import org.junit.jupiter.api.Test;

class JsonIndexStatementsTest {

  private static FindCollectionOperation.OrderBy by(String path, boolean ascending) {
    return new FindCollectionOperation.OrderBy(path, ascending);
  }

  @Test
  void sortedExpressionEndsWithTheId() {
    ObjectNode filter = JsonNodeFactory.instance.objectNode();
    filter.putObject("a").put("$eq", 1);
    assertThat(
            JsonIndexStatements.sortedExpression(
                filter, List.of(by("age", false), by("name", true)), 20, true, true))
        .isEqualTo(
            "{\"filter\":{\"a\":{\"$eq\":1}},\"sort\":{\"age\":-1,\"name\":1,\"_id\":1},\"skip\":20,\"refresh\":\"wait_for\"}");
  }

  @Test
  void sortedExpressionKeepsTheDirectionOfTheId() {
    assertThat(
            JsonIndexStatements.sortedExpression(null, List.of(by("_id", false)), 0, true, false))
        .isEqualTo("{\"sort\":{\"_id\":-1}}");
    assertThat(
            JsonIndexStatements.sortedExpression(null, List.of(by("age", true)), 0, false, false))
        .isEqualTo("{\"sort\":{\"age\":1}}");
  }

  @Test
  void countExpressionCarriesTheLimitOfTheCount() {
    ObjectNode filter = JsonNodeFactory.instance.objectNode();
    filter.putObject("a").put("$eq", 1);
    assertThat(JsonIndexStatements.countExpression(filter, 1001, true))
        .isEqualTo("{\"filter\":{\"a\":{\"$eq\":1}},\"max_count\":1001,\"refresh\":\"wait_for\"}");
    assertThat(JsonIndexStatements.countExpression(null, -1, false)).isEqualTo("{}");
  }
}
