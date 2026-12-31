package io.stargate.sgv2.jsonapi.service.cqldriver.executor;

import java.util.Map;
import java.util.stream.Collectors;

/**
 * The reasons a replica gives for a failed request in the database of the JSON index backend, with
 * their codes there: {@code RequestFailureReason} of that database. They are other numbers than
 * those of {@link RequestFailureReason}, and those from 500 can still change.
 */
public final class JsonIndexFailureReasons {

  public static final int INDEX_NOT_AVAILABLE = 6;
  public static final int INDEX_BUILD_IN_PROGRESS = 503;
  public static final int INDEX_OVERLOADED = 505;

  private static final Map<String, Integer> CODES =
      Map.ofEntries(
          Map.entry("UNKNOWN", 0),
          Map.entry("READ_TOO_MANY_TOMBSTONES", 1),
          Map.entry("TIMEOUT", 2),
          Map.entry("INCOMPATIBLE_SCHEMA", 3),
          Map.entry("READ_SIZE", 4),
          Map.entry("NODE_DOWN", 5),
          Map.entry("INDEX_NOT_AVAILABLE", INDEX_NOT_AVAILABLE),
          Map.entry("READ_TOO_MANY_INDEXES", 7),
          Map.entry("UNKNOWN_COLUMN", 500),
          Map.entry("UNKNOWN_TABLE", 501),
          Map.entry("REMOTE_STORAGE_FAILURE", 502),
          Map.entry("INDEX_BUILD_IN_PROGRESS", INDEX_BUILD_IN_PROGRESS),
          Map.entry("FEATURE_NEEDS_INDEX_REBUILD", 504),
          Map.entry("INDEX_OVERLOADED", INDEX_OVERLOADED),
          Map.entry("INDEX_RESULT_TOO_LARGE", 506),
          Map.entry("INDEX_RANGE_INCOMPLETE", 507));

  private static final Map<Integer, String> NAMES =
      CODES.entrySet().stream().collect(Collectors.toMap(Map.Entry::getValue, Map.Entry::getKey));

  private JsonIndexFailureReasons() {}

  /** The code of the reason, 0 ({@code UNKNOWN}) for a name that is not known here. */
  public static int codeOf(String name) {
    return CODES.getOrDefault(name, 0);
  }

  /** The name of the code; a code without a name here keeps its number, to tell reasons apart. */
  public static String nameOf(int code) {
    String name = NAMES.get(code);
    return name != null ? name : "UNKNOWN_" + code;
  }
}
