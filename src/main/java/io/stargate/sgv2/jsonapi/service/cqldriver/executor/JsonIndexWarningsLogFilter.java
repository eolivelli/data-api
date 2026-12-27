package io.stargate.sgv2.jsonapi.service.cqldriver.executor;

import io.quarkus.logging.LoggingFilter;
import java.util.logging.Filter;
import java.util.logging.LogRecord;

/**
 * Keeps out of the log the line that the driver writes for each response with a warning of the JSON
 * index: the warning goes to the client, in the status of the command.
 */
@LoggingFilter(name = JsonIndexWarningsLogFilter.NAME)
public final class JsonIndexWarningsLogFilter implements Filter {

  public static final String NAME = "json-index-warnings";

  @Override
  public boolean isLoggable(LogRecord record) {
    String logger = record.getLoggerName();
    if (logger == null || !logger.startsWith("com.datastax.oss.driver")) {
      return true;
    }
    Object[] parameters = record.getParameters();
    if (parameters != null) {
      for (Object parameter : parameters) {
        if (parameter != null && parameter.toString().contains(JsonIndexWarnings.PREFIX)) {
          return false;
        }
      }
    }
    String message = record.getMessage();
    return message == null || !message.contains(JsonIndexWarnings.PREFIX);
  }
}
