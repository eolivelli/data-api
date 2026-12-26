package io.stargate.sgv2.jsonapi.service.operation.collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.stargate.sgv2.jsonapi.TestConstants;
import io.stargate.sgv2.jsonapi.api.model.command.builders.FilterClauseBuilder;
import io.stargate.sgv2.jsonapi.config.OperationsConfig;
import io.stargate.sgv2.jsonapi.exception.FilterException;
import io.stargate.sgv2.jsonapi.service.operation.collections.JsonIndexFilterTranslator.Translation;
import io.stargate.sgv2.jsonapi.service.shredding.collections.DocumentId;
import io.stargate.sgv2.jsonapi.testresource.NoGlobalResourcesTestProfile;
import jakarta.inject.Inject;
import java.math.BigDecimal;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

@QuarkusTest
@TestProfile(NoGlobalResourcesTestProfile.Impl.class)
class JsonIndexFilterTranslatorTest {

  @Inject ObjectMapper objectMapper;
  @Inject OperationsConfig operationsConfig;

  private final TestConstants testConstants = new TestConstants();

  private Translation translate(String json) throws Exception {
    return JsonIndexFilterTranslator.translate(
        FilterClauseBuilder.builderFor(testConstants.COLLECTION_SCHEMA_OBJECT)
            .build(operationsConfig, objectMapper.readTree(json)));
  }

  /** As the text sent to the index: a number parsed from text is not the same node type. */
  private void assertSameJson(JsonNode actual, String expected) throws Exception {
    assertThat(objectMapper.readTree(actual.toString())).isEqualTo(objectMapper.readTree(expected));
  }

  private void assertFilter(String filter, String expected) throws Exception {
    Translation translation = translate(filter);
    assertThat(translation.matchesNothing()).isFalse();
    assertThat(translation.ids()).isNull();
    assertSameJson(translation.filter(), expected);
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          {"a": "x"}                             | {"a": {"$eq": "x"}}
          {"a": 5}                               | {"a": {"$eq": 5}}
          {"a": null}                            | {"a": {"$eq": null}}
          {"a.b.0": true}                        | {"a.b.0": {"$eq": true}}
          {"a&.b": 1}                            | {"a&.b": {"$eq": 1}}
          {"a": {"$date": 5}}                    | {"a": {"$eq": {"$date": 5}}}
          {"a": {"$uuid": "5b6962dd-3f90-4c93-8f61-eabfa4a803e2"}} | {"a": {"$eq": "5b6962dd-3f90-4c93-8f61-eabfa4a803e2"}}
          {"a": {"x": 1, "y": [2, {"$date": 3}]}} | {"a": {"$eq": {"x": 1, "y": [2, {"$date": 3}]}}}
          {"a": {"$eq": [1, 2]}}                 | {"a": {"$eq": [1, 2]}}
          {"a": {"$ne": "x"}}                    | {"a": {"$ne": "x"}}
          {"a": {"$gt": 1, "$lte": 5}}           | {"$and": [{"a": {"$gt": 1}}, {"a": {"$lte": 5}}]}
          {"a": {"$in": [1, "x", null]}}         | {"a": {"$in": [1, "x", null]}}
          {"a": {"$nin": [1]}}                   | {"a": {"$nin": [1]}}
          {"a": {"$exists": false}}              | {"a": {"$exists": false}}
          {"$vector": {"$exists": true}}         | {"$vector": {"$exists": true}}
          {"a": {"$size": 3}}                    | {"a": {"$size": 3}}
          {"a": {"$all": [1, 2]}}                | {"a": {"$all": [1, 2]}}
          {"a": 1, "b": 2}                       | {"$and": [{"a": {"$eq": 1}}, {"b": {"$eq": 2}}]}
          {"$or": [{"a": 1}, {"b": 2}]}          | {"$or": [{"a": {"$eq": 1}}, {"b": {"$eq": 2}}]}
          {"c": 3, "$or": [{"a": 1}, {"b": 2}]}  | {"$and": [{"$or": [{"a": {"$eq": 1}}, {"b": {"$eq": 2}}]}, {"c": {"$eq": 3}}]}
          {"$and": [{"a": 1}]}                   | {"a": {"$eq": 1}}
          """)
  void operators(String filter, String expected) throws Exception {
    assertFilter(filter, expected);
  }

  /** The clause comes with $not pushed down: nothing to do but for $all and $size. */
  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          {"$not": {"a": 1}}                     | {"a": {"$ne": 1}}
          {"$not": {"a": {"$gt": 1}}}            | {"a": {"$lte": 1}}
          {"$not": {"a": {"$exists": true}}}     | {"a": {"$exists": false}}
          {"$not": {"a": 1, "b": 2}}             | {"$or": [{"a": {"$ne": 1}}, {"b": {"$ne": 2}}]}
          {"$not": {"a": {"$all": [1, 2]}}}      | {"$not": {"a": {"$all": [1, 2]}}}
          {"$not": {"a": {"$size": 3}}}          | {"$not": {"a": {"$size": 3}}}
          {"$not": {"a": {"$size": 0}}}          | {"$not": {"a": {"$size": 0}}}
          {"$not": {"$not": {"a": {"$size": 3}}}} | {"a": {"$size": 3}}
          """)
  void negations(String filter, String expected) throws Exception {
    assertFilter(filter, expected);
  }

  /** What the Data API ignores must not reach the index, which reads it as "nothing". */
  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          {"$or": []}
          {"$and": []}
          {"$not": {}}
          {"$not": {"$and": []}}
          {"a": {}}
          {"a": {"$nin": []}}
          {"$or": [{"a": {"$in": []}}]}
          {"$or": [{"a": {"$nin": []}}, {"b": 1}]}
          """)
  void noCondition(String filter) throws Exception {
    Translation translation = translate(filter);
    assertThat(translation.matchesNothing()).isFalse();
    assertThat(translation.filter()).isNull();
    assertThat(translation.ids()).isNull();
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          {"b": 1, "$or": []}                         | {"b": {"$eq": 1}}
          {"a": {"$in": []}, "b": {"$in": [5]}}       | {"b": {"$in": [5]}}
          {"a": {"$nin": []}, "b": 1}                 | {"b": {"$eq": 1}}
          {"$or": [{"a": {"$in": []}}, {"b": 1}]}     | {"b": {"$eq": 1}}
          {"b": 1, "$and": [{"a": {"$in": []}}]}      | {"$and": [{"$or": []}, {"b": {"$eq": 1}}]}
          """)
  void ignoredBesideOthers(String filter, String expected) throws Exception {
    assertFilter(filter, expected);
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          {"a": {"$in": []}}
          {"_id": {"$in": []}}
          {"_id": {"$in": []}, "a": 1}
          """)
  void matchesNothing(String filter) throws Exception {
    assertThat(translate(filter).matchesNothing()).isTrue();
  }

  @Test
  void idConditionsOfTheIndex() throws Exception {
    Translation translation = translate("{\"_id\": {\"$ne\": \"it's\"}, \"a\": 1}");
    assertThat(translation.ids()).isNull();
    assertSameJson(
        translation.filter(),
        "{\"$and\": [{\"_id\": {\"$ne\": \"(1, 'it''s')\"}}, {\"a\": {\"$eq\": 1}}]}");

    translation = translate("{\"_id\": {\"$nin\": [5, true, \"k\"]}}");
    assertSameJson(
        translation.filter(),
        "{\"_id\": {\"$nin\": [\"(2, '5')\", \"(3, 'true')\", \"(1, 'k')\"]}}");
    assertSameJson(
        translate("{\"_id\": {\"$exists\": true}}").filter(), "{\"_id\": {\"$exists\": true}}");

    // ranges compare the key by value; the bound is the key, as for an equality
    // (the Data API accepts one condition on _id per command, so one bound)
    translation = translate("{\"_id\": {\"$lte\": 10.0}, \"a\": 1}");
    assertThat(translation.ids()).isNull();
    assertSameJson(
        translation.filter(),
        "{\"$and\": [{\"_id\": {\"$lte\": \"(2, '1E+1')\"}}, {\"a\": {\"$eq\": 1}}]}");

    // a negated equality is a $ne, also under the $or that the negation makes
    assertSameJson(
        translate("{\"$not\": {\"_id\": 1, \"a\": 2}}").filter(),
        "{\"$or\": [{\"_id\": {\"$ne\": \"(2, '1')\"}}, {\"a\": {\"$ne\": 2}}]}");
  }

  @Test
  void idIsTakenOut() throws Exception {
    Translation translation = translate("{\"_id\": \"k\", \"a\": 1}");
    assertThat(translation.ids()).containsExactly(DocumentId.fromString("k"));
    assertSameJson(translation.filter(), "{\"a\": {\"$eq\": 1}}");

    translation = translate("{\"$and\": [{\"_id\": {\"$in\": [1, \"k\", 1]}}]}");
    assertThat(translation.ids())
        .containsExactly(DocumentId.fromNumber(BigDecimal.ONE), DocumentId.fromString("k"));
    assertThat(translation.filter()).isNull();
    assertThat(translation.matchesNothing()).isFalse();
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          {"a": 1e400}
          {"a": {"$in": [1e400]}}
          """)
  void refused(String filter) {
    assertThatThrownBy(() -> translate(filter)).isInstanceOf(FilterException.class);
  }

  @Test
  void limitsOfTheIndex() throws Exception {
    String values =
        IntStream.range(0, 101).mapToObj(String::valueOf).collect(Collectors.joining(","));
    assertThatThrownBy(() -> translate("{\"a\": {\"$all\": [" + values + "]}}"))
        .isInstanceOf(FilterException.class)
        .hasMessageContaining("at most 100 values");

    // the Data API has the same limit of its own, and refuses first
    assertThat(translate(conditions(64)).filter()).isNotNull();
    assertThatThrownBy(() -> translate(conditions(65)))
        .isInstanceOf(FilterException.class)
        .hasMessageContaining("64");

    assertThat(translate(nested(16)).filter()).isNotNull();
    assertThatThrownBy(() -> translate(nested(17)))
        .isInstanceOf(FilterException.class)
        .hasMessageContaining("nested logical operators");
  }

  private static String conditions(int count) {
    return IntStream.range(0, count)
        .mapToObj(i -> "\"p" + i + "\": " + i)
        .collect(Collectors.joining(", ", "{", "}"));
  }

  /** {@code depth} nested logical operators, alternated so that none is merged with its parent. */
  private static String nested(int depth) {
    String filter = "{\"$or\": [{\"a\": 1}, {\"b\": 2}]}";
    for (int i = 1; i < depth; i++) {
      String operator = i % 2 == 1 ? "$and" : "$or";
      filter = "{\"" + operator + "\": [" + filter + ", {\"c\": " + i + "}]}";
    }
    return filter;
  }
}
