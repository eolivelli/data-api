package io.stargate.sgv2.jsonapi.service.cqldriver.executor;

import com.datastax.oss.driver.api.core.servererrors.OverloadedException;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.exception.APIException;
import io.stargate.sgv2.jsonapi.exception.DatabaseException;
import java.time.Duration;
import java.util.concurrent.CompletionException;
import java.util.function.Supplier;

/**
 * Runs again a statement that the database refused as overloaded. The database refuses before it
 * starts the statement (a conditional write before its Paxos round), so nothing was done and
 * running it again is safe.
 */
public final class OverloadRetries {

  static final Duration FIRST_BACK_OFF = Duration.ofMillis(100);
  static final Duration MAX_BACK_OFF = Duration.ofSeconds(1);
  static final Duration EXPIRE_IN = Duration.ofSeconds(10);

  private OverloadRetries() {}

  /** Runs the statement, and again while the database is overloaded, for ten seconds at most. */
  public static <T> Uni<T> retrying(Supplier<Uni<T>> statement) {
    return Uni.createFrom()
        .<T>deferred(statement::get)
        .onFailure(OverloadRetries::isOverloaded)
        .retry()
        .withBackOff(FIRST_BACK_OFF, MAX_BACK_OFF)
        .expireIn(EXPIRE_IN.toMillis());
  }

  /**
   * Whether the failure is the refusal of an overloaded database, as the driver or the API has it.
   */
  public static boolean isOverloaded(Throwable failure) {
    while (failure instanceof CompletionException && failure.getCause() != null) {
      failure = failure.getCause();
    }
    return failure instanceof OverloadedException
        || (failure instanceof APIException apiFailure
            && apiFailure.code.equals(DatabaseException.Code.OVERLOADED_DATABASE.name()));
  }
}
