package io.stargate.sgv2.jsonapi.service.cqldriver;

import com.datastax.dse.protocol.internal.DseProtocolV1ClientCodecs;
import com.datastax.dse.protocol.internal.DseProtocolV2ClientCodecs;
import com.datastax.dse.protocol.internal.ProtocolV4ClientCodecsForDse;
import com.datastax.oss.protocol.internal.Compressor;
import com.datastax.oss.protocol.internal.Frame;
import com.datastax.oss.protocol.internal.FrameCodec;
import com.datastax.oss.protocol.internal.PrimitiveCodec;
import com.datastax.oss.protocol.internal.ProtocolV3ClientCodecs;
import com.datastax.oss.protocol.internal.ProtocolV5ClientCodecs;
import com.datastax.oss.protocol.internal.ProtocolV6ClientCodecs;
import com.datastax.oss.protocol.internal.response.error.ReadFailure;
import io.netty.buffer.ByteBuf;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Gives a failed read of a JSON index the reasons of its replicas on protocol V4, where the
 * response has no reason map: they are read from the text of the error.
 *
 * <p>Only a read that the node marks with its warning {@code The read of the JSON index <name>
 * failed: ...} is touched, so the reads of other tables are as before. The text is the one of the
 * database, {@code Operation failed - received <R> responses and <F> failures: <REASON> from
 * /<address>:<port>, ...}; the codes are those of the database of the JSON index.
 */
public class JsonIndexReadFailureFrameCodec extends FrameCodec<ByteBuf> {

  private static final Logger LOG = LoggerFactory.getLogger(JsonIndexReadFailureFrameCodec.class);

  static final String WARNING_START = "The read of the JSON index ";
  static final String WARNING_FAILED = " failed: ";

  private static final Pattern REASON_OF_REPLICA =
      Pattern.compile("([A-Z][A-Z0-9_]*) from [^/,\\s]*/([0-9a-fA-F:.\\[\\]]+)");

  /** The reasons a read of a JSON index can fail for, with their codes in the database. */
  private static final Map<String, Integer> CODES =
      Map.ofEntries(
          Map.entry("READ_TOO_MANY_TOMBSTONES", 1),
          Map.entry("TIMEOUT", 2),
          Map.entry("INCOMPATIBLE_SCHEMA", 3),
          Map.entry("READ_SIZE", 4),
          Map.entry("NODE_DOWN", 5),
          Map.entry("INDEX_NOT_AVAILABLE", 6),
          Map.entry("READ_TOO_MANY_INDEXES", 7),
          Map.entry("UNKNOWN_COLUMN", 500),
          Map.entry("UNKNOWN_TABLE", 501),
          Map.entry("REMOTE_STORAGE_FAILURE", 502),
          Map.entry("INDEX_BUILD_IN_PROGRESS", 503),
          Map.entry("FEATURE_NEEDS_INDEX_REBUILD", 504),
          Map.entry("INDEX_OVERLOADED", 505),
          Map.entry("INDEX_RESULT_TOO_LARGE", 506),
          Map.entry("INDEX_RANGE_INCOMPLETE", 507));

  public JsonIndexReadFailureFrameCodec(
      PrimitiveCodec<ByteBuf> primitiveCodec, Compressor<ByteBuf> compressor) {
    // the groups of DefaultDriverContext.buildFrameCodec()
    super(
        primitiveCodec,
        compressor,
        new ProtocolV3ClientCodecs(),
        new ProtocolV4ClientCodecsForDse(),
        new ProtocolV5ClientCodecs(),
        new ProtocolV6ClientCodecs(),
        new DseProtocolV1ClientCodecs(),
        new DseProtocolV2ClientCodecs());
  }

  @Override
  public Frame decode(ByteBuf buffer) {
    return withReasons(super.decode(buffer));
  }

  /** The frame, with the reasons of its text when it is a failed read of a JSON index without. */
  static Frame withReasons(Frame frame) {
    if (!(frame.message instanceof ReadFailure failure)
        || (failure.reasonMap != null && !failure.reasonMap.isEmpty())
        || frame.warnings == null
        || frame.warnings.stream().noneMatch(JsonIndexReadFailureFrameCodec::isOfJsonIndex)) {
      return frame;
    }
    Map<InetAddress, Integer> reasons = reasonsIn(failure.message);
    if (reasons.isEmpty()) {
      return frame;
    }
    LOG.debug("Reasons of a failed read of a JSON index, from its text: {}", failure.message);
    return new Frame(
        frame.protocolVersion,
        frame.beta,
        frame.streamId,
        frame.tracing,
        frame.tracingId,
        frame.size,
        frame.compressedSize,
        frame.customPayload,
        frame.warnings,
        new ReadFailure(
            failure.message,
            failure.consistencyLevel,
            failure.received,
            failure.blockFor,
            failure.numFailures,
            reasons,
            failure.dataPresent));
  }

  private static boolean isOfJsonIndex(String warning) {
    return warning.startsWith(WARNING_START) && warning.contains(WARNING_FAILED);
  }

  /** The reason of each replica that the text names; a reason without a code here is 0. */
  static Map<InetAddress, Integer> reasonsIn(String text) {
    Map<InetAddress, Integer> reasons = new LinkedHashMap<>();
    if (text == null) {
      return reasons;
    }
    Matcher matcher = REASON_OF_REPLICA.matcher(text);
    while (matcher.find()) {
      InetAddress address = addressOf(matcher.group(2));
      if (address != null) {
        reasons.put(address, CODES.getOrDefault(matcher.group(1), 0));
      }
    }
    return reasons;
  }

  /** The address of {@code 127.0.0.1:7000}, {@code [::1]:7000} or the same without a port. */
  private static InetAddress addressOf(String endpoint) {
    String host = endpoint;
    if (host.startsWith("[")) {
      int end = host.indexOf(']');
      if (end < 0) {
        return null;
      }
      host = host.substring(1, end);
    } else if (host.indexOf(':') >= 0 && host.indexOf(':') == host.lastIndexOf(':')) {
      host = host.substring(0, host.indexOf(':'));
    }
    if (host.isEmpty() || host.indexOf('[') >= 0 || host.indexOf(']') >= 0) {
      return null;
    }
    try {
      // only digits, dots and colons get here: a literal, no name is looked up
      return InetAddress.getByName(host);
    } catch (UnknownHostException e) {
      return null;
    }
  }
}
