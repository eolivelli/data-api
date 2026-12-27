package io.stargate.sgv2.jsonapi.service.cqldriver.executor;

import io.stargate.sgv2.jsonapi.exception.WarningException;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The warnings of the JSON index met by the statements of one command: the index tells with a CQL
 * client warning that an answer can miss rows, or that a count can be off. One of each kind is kept
 * for the command, whatever the number of statements and pages.
 */
public final class JsonIndexWarnings {

  /** How every warning of the JSON index starts; other CQL warnings are not for the client. */
  public static final String PREFIX = "The answer of the JSON index ";

  // kind of warning (its text without the numbers) -> first text met
  private final Map<String, String> texts = Collections.synchronizedMap(new LinkedHashMap<>());

  /** Keeps the warnings of the JSON index among the warnings of a CQL response. */
  public void collect(List<String> cqlWarnings) {
    if (cqlWarnings == null) {
      return;
    }
    for (String warning : cqlWarnings) {
      if (warning != null && warning.startsWith(PREFIX)) {
        texts.putIfAbsent(warning.replaceAll("\\d+", "#"), warning);
      }
    }
  }

  /** What tells a count that can be off from an answer that can miss rows. */
  static final String COUNT_MAY_BE_OFF = " can be off because of ";

  private static WarningException.Code code(String text) {
    return text.contains(COUNT_MAY_BE_OFF)
        ? WarningException.Code.JSON_INDEX_COUNT_MAY_BE_OFF
        : WarningException.Code.JSON_INDEX_ANSWER_MAY_MISS_ROWS;
  }

  public List<WarningException> warnings() {
    synchronized (texts) {
      return texts.values().stream().map(text -> code(text).get(Map.of("warning", text))).toList();
    }
  }
}
