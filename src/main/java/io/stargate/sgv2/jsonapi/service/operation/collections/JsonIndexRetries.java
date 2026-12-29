package io.stargate.sgv2.jsonapi.service.operation.collections;

import com.datastax.oss.driver.api.core.servererrors.OverloadedException;
import com.datastax.oss.driver.api.core.servererrors.ReadFailureException;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.exception.APIException;
import io.stargate.sgv2.jsonapi.exception.DatabaseException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * Retries a read of a JSON index collection that failed because the index could not answer for the
 * moment: it is being built ({@code INDEX_BUILD_IN_PROGRESS}, after a node restart for example) or
 * it has too many reads waiting ({@code INDEX_OVERLOADED}). The other failures are not retried.
 *
 * <p>The reason of a read failure is only known with protocol V5. The driver of this API uses V4
 * (on V5 it loses the connection on a CAS write timeout), so a read failure has no reasons, is not
 * retried here and does not make a sort fall back to memory; an overloaded node is still retried.
 */
final class JsonIndexRetries {

  static final int INDEX_NOT_AVAILABLE = 6;
  static final int INDEX_BUILD_IN_PROGRESS = 503;
  static final int INDEX_OVERLOADED = 505;

  private static final Set<Integer> RETRYABLE = Set.of(INDEX_BUILD_IN_PROGRESS, INDEX_OVERLOADED);
  private static final Set<String> RETRYABLE_NAMES =
      Set.of("INDEX_BUILD_IN_PROGRESS", "INDEX_OVERLOADED");
  private static final Pattern REASONS_IN_TEXT =
      Pattern.compile("node failures reasons was: ([A-Z_, ]+)\\.");

  static final String NOT_A_SORT_PATH = "Not a sort path of the table";

  /** In the reason of a query that is too expensive: the setting that bounds undecided rows. */
  static final String MAX_REJECTED_CANDIDATES = "json_index.max_rejected_candidates";

  static final Duration FIRST_BACK_OFF = Duration.ofMillis(100);
  static final Duration MAX_BACK_OFF = Duration.ofSeconds(1);
  static final Duration EXPIRE_IN = Duration.ofSeconds(10);

  private JsonIndexRetries() {}

  /** Runs the read, and again while it fails for a reason that passes, for ten seconds at most. */
  static <T> Uni<T> retrying(Supplier<Uni<T>> read) {
    return Uni.createFrom()
        .<T>deferred(read::get)
        .onFailure(JsonIndexRetries::isRetryable)
        .retry()
        .withBackOff(FIRST_BACK_OFF, MAX_BACK_OFF)
        .expireIn(EXPIRE_IN.toMillis());
  }

  /**
   * As {@link #retrying(Supplier)} for a sort in the index, which a path index that is building or
   * not available refuses: that lasts as long as the build of an index, the caller sorts in memory
   * instead.
   */
  static <T> Uni<T> retryingSorted(Supplier<Uni<T>> read) {
    return Uni.createFrom()
        .<T>deferred(read::get)
        .onFailure(failure -> isRetryable(failure) && !isBuilding(failure))
        .retry()
        .withBackOff(FIRST_BACK_OFF, MAX_BACK_OFF)
        .expireIn(EXPIRE_IN.toMillis());
  }

  /**
   * Whether every replica that failed did so because its index cannot answer: it is building, or it
   * is not available (the node is stopping, the index failed).
   */
  static boolean isBuilding(Throwable failure) {
    return allReasonsIn(
        failure,
        Set.of(INDEX_BUILD_IN_PROGRESS, INDEX_NOT_AVAILABLE),
        Set.of("INDEX_BUILD_IN_PROGRESS", "INDEX_NOT_AVAILABLE"));
  }

  /**
   * Whether the index refused a sort on a path that is not a sort path of the table: the path index
   * was dropped, and the schema this API has is older.
   */
  static boolean isNotSortPath(Throwable failure) {
    return textOf(failure).contains(NOT_A_SORT_PATH);
  }

  /**
   * Whether the index refused a sort as too expensive because of the documents it cannot decide on
   * (the filter is on values it does not have in full, such as long strings): the filter alone can
   * still be answered.
   */
  static boolean isSortWithTooManyUndecided(Throwable failure) {
    return textOf(failure).contains(MAX_REJECTED_CANDIDATES);
  }

  private static String textOf(Throwable failure) {
    while (failure instanceof CompletionException && failure.getCause() != null) {
      failure = failure.getCause();
    }
    String text =
        failure instanceof APIException apiFailure ? apiFailure.body : failure.getMessage();
    return text == null ? "" : text;
  }

  /**
   * Whether every replica that failed did so for a reason that passes.
   *
   * <p>The read path has turned the failure of the driver into an error of the API before it gets
   * here, and the count wraps that one again: the reasons are read from the text of the error, as
   * {@code DefaultDriverExceptionHandler} names them for a JSON index collection.
   */
  static boolean isRetryable(Throwable failure) {
    return isOverloaded(failure) || allReasonsIn(failure, RETRYABLE, RETRYABLE_NAMES);
  }

  /** Whether the node refused the statement because it has too many running, counts for example. */
  private static boolean isOverloaded(Throwable failure) {
    while (failure instanceof CompletionException && failure.getCause() != null) {
      failure = failure.getCause();
    }
    return failure instanceof OverloadedException;
  }

  private static boolean allReasonsIn(Throwable failure, Set<Integer> codes, Set<String> names) {
    while (failure instanceof CompletionException && failure.getCause() != null) {
      failure = failure.getCause();
    }
    if (failure instanceof ReadFailureException readFailure) {
      var reasons = readFailure.getReasonMap().values();
      return !reasons.isEmpty() && codes.containsAll(reasons);
    }
    if (failure instanceof APIException apiFailure
        && (apiFailure.code.equals(DatabaseException.Code.FAILED_READ_REQUEST.name())
            || apiFailure.code.equals(DatabaseException.Code.COUNT_READ_FAILED.name()))) {
      var matcher = REASONS_IN_TEXT.matcher(apiFailure.body);
      return matcher.find()
          && Arrays.stream(matcher.group(1).split(",")).map(String::trim).allMatch(names::contains);
    }
    return false;
  }
}
