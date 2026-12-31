package io.stargate.sgv2.jsonapi.service.cqldriver.executor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import com.datastax.oss.driver.api.core.metadata.Node;
import com.datastax.oss.driver.api.core.servererrors.OverloadedException;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.exception.DatabaseException;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

public class OverloadRetriesTest {

  private static RuntimeException overloadedOfApi() {
    return DatabaseException.Code.OVERLOADED_DATABASE.get(
        Map.of("keyspace", "ks", "table", "t", "errorMessage", "overloaded"));
  }

  @Test
  public void overloadIsRecognisedAsTheDriverAndTheApiHaveIt() {
    var ofDriver = new OverloadedException(mock(Node.class));
    assertThat(OverloadRetries.isOverloaded(ofDriver)).isTrue();
    assertThat(OverloadRetries.isOverloaded(new CompletionException(ofDriver))).isTrue();
    assertThat(OverloadRetries.isOverloaded(overloadedOfApi())).isTrue();
    assertThat(OverloadRetries.isOverloaded(new IllegalStateException("x"))).isFalse();
    assertThat(
            OverloadRetries.isOverloaded(
                DatabaseException.Code.COUNT_READ_FAILED.get(Map.of("errorMessage", "x"))))
        .isFalse();
  }

  @Test
  public void statementIsRunAgainWhileTheDatabaseIsOverloaded() {
    var calls = new AtomicInteger();
    String answer =
        OverloadRetries.retrying(
                () ->
                    calls.incrementAndGet() < 3
                        ? Uni.createFrom().<String>failure(overloadedOfApi())
                        : Uni.createFrom().item("ok"))
            .await()
            .indefinitely();
    assertThat(answer).isEqualTo("ok");
    assertThat(calls.get()).isEqualTo(3);
  }

  @Test
  public void otherFailuresAreNotRunAgain() {
    var calls = new AtomicInteger();
    assertThatThrownBy(
            () ->
                OverloadRetries.retrying(
                        () -> {
                          calls.incrementAndGet();
                          return Uni.createFrom().<String>failure(new IllegalStateException("x"));
                        })
                    .await()
                    .indefinitely())
        .isInstanceOf(IllegalStateException.class);
    assertThat(calls.get()).isEqualTo(1);
  }
}
