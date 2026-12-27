package io.stargate.sgv2.jsonapi.service.cqldriver.executor;

import static org.assertj.core.api.Assertions.assertThat;

import io.stargate.sgv2.jsonapi.exception.WarningException;
import java.util.List;
import org.junit.jupiter.api.Test;

class JsonIndexWarningsTest {

  private static final String IMPORT =
      "The answer of the JSON index c_doc_json can miss rows received by an import or a repair until they are indexed";

  @Test
  void keepsOneWarningOfEachKind() {
    var warnings = new JsonIndexWarnings();
    warnings.collect(List.of("Aggregation query used without partition key", IMPORT));
    warnings.collect(
        List.of(
            "The answer of the JSON index c_doc_json can miss up to 3 rows whose documents the sort cannot place"));
    warnings.collect(
        List.of(
            IMPORT,
            "The answer of the JSON index c_doc_json can miss up to 5 rows whose documents the sort cannot place"));

    assertThat(warnings.warnings())
        .extracting(warning -> warning.code)
        .containsExactly(
            WarningException.Code.JSON_INDEX_ANSWER_MAY_MISS_ROWS.name(),
            WarningException.Code.JSON_INDEX_ANSWER_MAY_MISS_ROWS.name());
    assertThat(warnings.warnings().get(0).getMessage()).contains(IMPORT);
    assertThat(warnings.warnings().get(1).getMessage()).contains("up to 3 rows");
  }

  @Test
  void otherWarningsAreNotForTheClient() {
    var warnings = new JsonIndexWarnings();
    warnings.collect(List.of("Aggregation query used without partition key"));
    assertThat(warnings.warnings()).isEmpty();
  }

  @Test
  void countThatCanBeOffHasItsOwnCode() {
    var warnings = new JsonIndexWarnings();
    warnings.collect(
        List.of(
            "The answer of the JSON index c_doc_json can be off because of 500 documents: the index cannot tell whether they match, and they are too many to be read"));
    assertThat(warnings.warnings())
        .extracting(warning -> warning.code)
        .containsExactly(WarningException.Code.JSON_INDEX_COUNT_MAY_BE_OFF.name());
  }
}
