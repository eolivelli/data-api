package io.stargate.sgv2.jsonapi.service.operation.collections;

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
 * <p>The reason of a read failure is only known with protocol V5.
 */
final class JsonIndexRetries {

  static final int INDEX_BUILD_IN_PROGRESS = 503;
  static final int INDEX_OVERLOADED = 505;

  private static final Set<Integer> RETRYABLE = Set.of(INDEX_BUILD_IN_PROGRESS, INDEX_OVERLOADED);
  private static final Set<String> RETRYABLE_NAMES =
      Set.of("INDEX_BUILD_IN_PROGRESS", "INDEX_OVERLOADED");
  private static final Pattern REASONS_IN_TEXT =
      Pattern.compile("node failures reasons was: ([A-Z_, ]+)\\.");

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
   * Whether every replica that failed did so for a reason that passes.
   *
   * <p>The read path has turned the failure of the driver into an error of the API before it gets
   * here, and the count wraps that one again: the reasons are read from the text of the error, as
   * {@code DefaultDriverExceptionHandler} names them for a JSON index collection.
   */
  static boolean isRetryable(Throwable failure) {
    while (failure instanceof CompletionException && failure.getCause() != null) {
      failure = failure.getCause();
    }
    if (failure instanceof ReadFailureException readFailure) {
      var reasons = readFailure.getReasonMap().values();
      return !reasons.isEmpty() && RETRYABLE.containsAll(reasons);
    }
    if (failure instanceof APIException apiFailure
        && (apiFailure.code.equals(DatabaseException.Code.FAILED_READ_REQUEST.name())
            || apiFailure.code.equals(DatabaseException.Code.COUNT_READ_FAILED.name()))) {
      var matcher = REASONS_IN_TEXT.matcher(apiFailure.body);
      return matcher.find()
          && Arrays.stream(matcher.group(1).split(","))
              .map(String::trim)
              .allMatch(RETRYABLE_NAMES::contains);
    }
    return false;
  }
}
