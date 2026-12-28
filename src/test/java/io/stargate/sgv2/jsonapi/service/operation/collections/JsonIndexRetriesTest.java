package io.stargate.sgv2.jsonapi.service.operation.collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import com.datastax.oss.driver.api.core.ConsistencyLevel;
import com.datastax.oss.driver.api.core.metadata.Node;
import com.datastax.oss.driver.api.core.servererrors.OverloadedException;
import com.datastax.oss.driver.api.core.servererrors.ReadFailureException;
import io.smallrye.mutiny.Uni;
import java.net.InetAddress;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

public class JsonIndexRetriesTest {

  private static ReadFailureException readFailure(Integer... reasons) {
    var byNode = new java.util.HashMap<InetAddress, Integer>();
    for (int i = 0; i < reasons.length; i++) {
      byNode.put(InetAddress.getLoopbackAddress(), reasons[i]);
    }
    return new ReadFailureException(
        mock(Node.class), ConsistencyLevel.LOCAL_QUORUM, 0, 1, reasons.length, false, byNode);
  }

  @Test
  public void buildInProgressAndOverloadedAreRetryable() {
    assertThat(JsonIndexRetries.isRetryable(readFailure(503))).isTrue();
    assertThat(JsonIndexRetries.isRetryable(readFailure(505))).isTrue();
    assertThat(JsonIndexRetries.isRetryable(new CompletionException(readFailure(503)))).isTrue();
  }

  @Test
  public void otherFailuresAreNot() {
    assertThat(JsonIndexRetries.isRetryable(readFailure(6))).isFalse();
    assertThat(JsonIndexRetries.isRetryable(readFailure(506))).isFalse();
    assertThat(JsonIndexRetries.isRetryable(readFailure(507))).isFalse();
    assertThat(JsonIndexRetries.isRetryable(readFailure(0))).isFalse();
    assertThat(JsonIndexRetries.isRetryable(readFailure())).isFalse();
    assertThat(JsonIndexRetries.isRetryable(new IllegalStateException("x"))).isFalse();
  }

  @Test
  public void readIsRunAgainUntilItAnswers() {
    var calls = new AtomicInteger();
    String answer =
        JsonIndexRetries.retrying(
                () ->
                    calls.incrementAndGet() < 3
                        ? Uni.createFrom().<String>failure(readFailure(503))
                        : Uni.createFrom().item("ok"))
            .await()
            .indefinitely();
    assertThat(answer).isEqualTo("ok");
    assertThat(calls.get()).isEqualTo(3);
  }

  @Test
  public void otherFailureIsNotRunAgain() {
    var calls = new AtomicInteger();
    assertThatThrownBy(
            () ->
                JsonIndexRetries.retrying(
                        () -> {
                          calls.incrementAndGet();
                          return Uni.createFrom().<String>failure(readFailure(506));
                        })
                    .await()
                    .indefinitely())
        .isInstanceOf(ReadFailureException.class);
    assertThat(calls.get()).isEqualTo(1);
  }

  @Test
  public void sortDoesNotWaitForAPathThatIsBuilding() {
    assertThat(JsonIndexRetries.isBuilding(readFailure(503))).isTrue();
    assertThat(JsonIndexRetries.isBuilding(readFailure(6))).isTrue();
    assertThat(JsonIndexRetries.isBuilding(readFailure(503, 6))).isTrue();
    assertThat(JsonIndexRetries.isBuilding(readFailure(505))).isFalse();
    assertThat(JsonIndexRetries.isBuilding(readFailure(503, 505))).isFalse();

    var calls = new AtomicInteger();
    assertThatThrownBy(
            () ->
                JsonIndexRetries.retryingSorted(
                        () -> {
                          calls.incrementAndGet();
                          return Uni.createFrom().<String>failure(readFailure(503));
                        })
                    .await()
                    .indefinitely())
        .isInstanceOf(ReadFailureException.class);
    assertThat(calls.get()).isEqualTo(1);

    calls.set(0);
    assertThat(
            JsonIndexRetries.retryingSorted(
                    () ->
                        calls.incrementAndGet() < 2
                            ? Uni.createFrom().<String>failure(readFailure(505))
                            : Uni.createFrom().item("ok"))
                .await()
                .indefinitely())
        .isEqualTo("ok");
  }

  @Test
  public void droppedSortPathIsRecognised() {
    assertThat(
            JsonIndexRetries.isNotSortPath(
                new IllegalArgumentException("Not a sort path of the table, at path 'sort.age'")))
        .isTrue();
    assertThat(JsonIndexRetries.isNotSortPath(new IllegalArgumentException("other"))).isFalse();
  }

  @Test
  public void sortWithTooManyUndecidedDocumentsIsRecognised() {
    String beginning = "The query of the JSON index docs_index is too expensive: ";
    assertThat(
            JsonIndexRetries.isSortWithTooManyUndecided(
                new IllegalArgumentException(
                    beginning
                        + "its filter matches or not by values that the index does not have in"
                        + " full, such as long strings, and a page of its sort may read"
                        + " json_index.max_rejected_candidates (10000 on the coordinator) rows"
                        + " for them: add a selective condition that the index can decide")))
        .isTrue();
    assertThat(
            JsonIndexRetries.isSortWithTooManyUndecided(
                new IllegalArgumentException(
                    beginning
                        + "a page of its sort needs more than json_index.search_merge_space"
                        + " (67108864 bytes on the coordinator): use a lower LIMIT or skip, or a"
                        + " smaller page")))
        .isFalse();
  }

  @Test
  public void overloadedNodeIsRetried() {
    assertThat(JsonIndexRetries.isRetryable(new OverloadedException(null, "too many counts")))
        .isTrue();
  }
}
