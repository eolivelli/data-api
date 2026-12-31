package io.stargate.sgv2.jsonapi.service.cqldriver;

import static org.assertj.core.api.Assertions.assertThat;

import com.datastax.oss.protocol.internal.Frame;
import com.datastax.oss.protocol.internal.Message;
import com.datastax.oss.protocol.internal.response.error.ReadFailure;
import com.datastax.oss.protocol.internal.response.error.ReadTimeout;
import java.net.InetAddress;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

public class JsonIndexReadFailureFrameCodecTest {

  private static final String WARNING =
      "The read of the JSON index c_doc_json failed: INDEX_BUILD_IN_PROGRESS";
  private static final String TEXT =
      "Operation failed - received 0 responses and 3 failures: INDEX_BUILD_IN_PROGRESS from"
          + " /127.0.2.1:7000, INDEX_OVERLOADED from /127.0.2.2:7000, INDEX_NOT_AVAILABLE from"
          + " /127.0.2.3:7000";

  private static Frame frame(Message message, String... warnings) {
    return Frame.forResponse(4, 1, null, Frame.NO_PAYLOAD, List.of(warnings), message);
  }

  private static ReadFailure readFailure(String text, Map<InetAddress, Integer> reasons) {
    return new ReadFailure(text, 6, 0, 2, 3, reasons, false);
  }

  private static InetAddress address(String literal) throws Exception {
    return InetAddress.getByName(literal);
  }

  @Test
  public void reasonsAreReadFromTheTextOfAFailedReadOfAJsonIndex() throws Exception {
    Frame decoded =
        JsonIndexReadFailureFrameCodec.withReasons(frame(readFailure(TEXT, Map.of()), WARNING));

    ReadFailure failure = (ReadFailure) decoded.message;
    assertThat(failure.reasonMap)
        .containsOnly(
            Map.entry(address("127.0.2.1"), 503),
            Map.entry(address("127.0.2.2"), 505),
            Map.entry(address("127.0.2.3"), 6));
    assertThat(failure.message).isEqualTo(TEXT);
    assertThat(failure.numFailures).isEqualTo(3);
    assertThat(failure.blockFor).isEqualTo(2);
    assertThat(decoded.streamId).isEqualTo(1);
    assertThat(decoded.warnings).containsExactly(WARNING);
  }

  @Test
  public void aReadOfAnotherTableIsLeftAsItIs() {
    Frame frame = frame(readFailure(TEXT, Map.of()));
    assertThat(JsonIndexReadFailureFrameCodec.withReasons(frame)).isSameAs(frame);

    frame = frame(readFailure(TEXT, Map.of()), "Read 5000 live rows and 10 tombstone cells");
    assertThat(JsonIndexReadFailureFrameCodec.withReasons(frame)).isSameAs(frame);
  }

  @Test
  public void reasonsOfTheResponseAreKept() throws Exception {
    Frame frame = frame(readFailure(TEXT, Map.of(address("127.0.2.9"), 2)), WARNING);
    assertThat(JsonIndexReadFailureFrameCodec.withReasons(frame)).isSameAs(frame);
  }

  @Test
  public void otherMessagesAndTextsWithoutReasonsAreLeftAsTheyAre() {
    Frame frame = frame(new ReadTimeout(TEXT, 6, 0, 2, false), WARNING);
    assertThat(JsonIndexReadFailureFrameCodec.withReasons(frame)).isSameAs(frame);

    frame =
        frame(
            readFailure("Operation failed - received 0 responses and 3 failures", Map.of()),
            WARNING);
    assertThat(JsonIndexReadFailureFrameCodec.withReasons(frame)).isSameAs(frame);
  }

  @Test
  public void addressesAndUnknownReasons() throws Exception {
    assertThat(
            JsonIndexReadFailureFrameCodec.reasonsIn(
                "failures: SOMETHING_NEW from /[0:0:0:0:0:0:0:1]:7000, TIMEOUT from /10.0.0.1,"
                    + " INDEX_RANGE_INCOMPLETE from host.example/10.0.0.2:7000, UNKNOWN from"
                    + " /nowhere:1"))
        .containsOnly(
            Map.entry(address("::1"), 0),
            Map.entry(address("10.0.0.1"), 2),
            Map.entry(address("10.0.0.2"), 507));
    assertThat(JsonIndexReadFailureFrameCodec.reasonsIn(null)).isEmpty();
  }
}
