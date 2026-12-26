package io.stargate.sgv2.jsonapi.service.operation.collections;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.stargate.sgv2.jsonapi.api.model.command.clause.filter.ArrayComparisonOperator;
import io.stargate.sgv2.jsonapi.api.model.command.clause.filter.ComparisonExpression;
import io.stargate.sgv2.jsonapi.api.model.command.clause.filter.ElementComparisonOperator;
import io.stargate.sgv2.jsonapi.api.model.command.clause.filter.FilterClause;
import io.stargate.sgv2.jsonapi.api.model.command.clause.filter.FilterOperation;
import io.stargate.sgv2.jsonapi.api.model.command.clause.filter.LogicalExpression;
import io.stargate.sgv2.jsonapi.api.model.command.clause.filter.ValueComparisonOperator;
import io.stargate.sgv2.jsonapi.config.constants.DocumentConstants;
import io.stargate.sgv2.jsonapi.exception.FilterException;
import io.stargate.sgv2.jsonapi.service.shredding.collections.DocumentId;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;

/**
 * Translates a validated collection {@link FilterClause} into the {@code filter} of a JSON index
 * expression.
 *
 * <p>The clause has {@code $not} already pushed down to the operators. A top-level {@code _id}
 * {@code $eq} or {@code $in} is not part of the filter: it is returned apart, to be sent as a
 * restriction on the partition key.
 *
 * <p>What the Data API ignores is left out, because the index would read it as "matches nothing":
 * an empty {@code $in} beside one with values, an empty {@code $nin}. What the index refuses is
 * refused here, with an API error.
 */
public final class JsonIndexFilterTranslator {

  /** Limits of the index, see its {@code max_in_values} and {@code max_filter_depth}. */
  static final int MAX_LIST_VALUES = 100;

  static final int MAX_DEPTH = 16;
  static final int MAX_FILTER_OBJECTS = 256;

  /** Conditions of a filter, {@code max_filter_properties} of the index. */
  static final int MAX_CONDITIONS = 64;

  private static final JsonNodeFactory NODES = JsonNodeFactory.instance;

  /**
   * @param ids documents to read by key, null when the filter does not restrict {@code _id}
   * @param filter the filter of the expression, null when there is no condition beside the ids
   * @param matchesNothing the filter can match no document, nothing has to be read
   */
  public record Translation(List<DocumentId> ids, ObjectNode filter, boolean matchesNothing) {}

  private List<DocumentId> ids;

  private JsonIndexFilterTranslator() {}

  public static Translation translate(FilterClause filterClause) {
    if (filterClause == null || filterClause.isEmpty()) {
      return new Translation(null, null, false);
    }
    var translator = new JsonIndexFilterTranslator();
    ObjectNode filter = translator.level(filterClause.logicalExpression(), true);

    boolean nothing = translator.ids != null && translator.ids.isEmpty();
    if (filter != null && isConstant(filter, "$or")) {
      nothing = true;
      filter = null;
    } else if (filter != null && isConstant(filter, "$and")) {
      filter = null;
    }
    if (filter != null) {
      checkLimits(filter);
    }
    return new Translation(translator.ids, filter, nothing);
  }

  /**
   * @param andOnly the expression is reached from the root through conjunctions only
   * @return null when the expression adds no condition
   */
  private ObjectNode level(LogicalExpression expression, boolean andOnly) {
    boolean isAnd = expression.getLogicalRelation() == LogicalExpression.LogicalOperator.AND;
    List<ObjectNode> conditions = new ArrayList<>();

    for (LogicalExpression sub : expression.logicalExpressions) {
      ObjectNode node = level(sub, andOnly && isAnd);
      if (node != null) {
        conditions.add(node);
      }
    }

    boolean hasIn = false;
    boolean hasNin = false;
    boolean everyInEmpty = true;
    boolean everyNinEmpty = true;

    for (ComparisonExpression comparison : expression.comparisonExpressions) {
      String path = comparison.getPath();
      for (FilterOperation<?> operation : comparison.getFilterOperations()) {
        if (DocumentConstants.Fields.DOC_ID.equals(path)
            && operation.operator() != ValueComparisonOperator.NE
            && operation.operator() != ValueComparisonOperator.NIN
            && operation.operator() != ElementComparisonOperator.EXISTS) {
          takeId(operation, andOnly && isAnd);
          continue;
        }
        if (operation.operator() == ValueComparisonOperator.IN) {
          hasIn = true;
          if (((List<?>) operation.operand().value()).isEmpty()) {
            continue;
          }
          everyInEmpty = false;
        } else if (operation.operator() == ValueComparisonOperator.NIN) {
          hasNin = true;
          if (((List<?>) operation.operand().value()).isEmpty()) {
            continue;
          }
          everyNinEmpty = false;
        }
        conditions.add(condition(path, operation));
      }
    }

    // the two rules of the Data API for empty lists, as ExpressionBuilder applies them
    if (hasNin && everyNinEmpty && !isAnd) {
      return logical("$and", List.of()); // every document
    }
    if (hasIn && everyInEmpty && isAnd) {
      return logical("$or", List.of()); // no document
    }
    if (conditions.isEmpty()) {
      return null;
    }
    if (conditions.size() == 1) {
      return conditions.getFirst();
    }
    return logical(isAnd ? "$and" : "$or", conditions);
  }

  private void takeId(FilterOperation<?> operation, boolean topLevel) {
    Object value = operation.operand().value();
    List<DocumentId> found;
    if (operation.operator() == ValueComparisonOperator.EQ && value instanceof DocumentId id) {
      found = List.of(id);
    } else if (operation.operator() == ValueComparisonOperator.IN && value instanceof List<?> l) {
      found = l.stream().map(DocumentId.class::cast).distinct().toList();
    } else {
      // $ne, $nin and $exists go to the index as conditions; ranges wait for a decision on the type
      // of the
      // key, which has no order
      throw FilterException.Code.FILTER_UNSUPPORTED_OPERATOR.get(
          Map.of(
              "message",
              "'_id' with operator '%s' on a JSON index collection: only '$eq', '$in', '$ne', '$nin' and '$exists' are supported"
                  .formatted(operation.operator().getOperator())));
    }
    if (!topLevel) {
      throw FilterException.Code.FILTER_INVALID_EXPRESSION.get(
          Map.of("message", "'_id' can not be used under '$or' or '$not'"));
    }
    if (ids != null) {
      throw FilterException.Code.FILTER_MULTIPLE_ID_FILTER.get();
    }
    ids = found;
  }

  private static ObjectNode condition(String path, FilterOperation<?> operation) {
    Object value = operation.operand().value();
    return switch (operation.operator()) {
      case ValueComparisonOperator op when op == ValueComparisonOperator.MATCH ->
          throw FilterException.Code.FILTER_UNSUPPORTED_OPERATOR.get(
              Map.of("message", "'$match' on a JSON index collection"));
      case ValueComparisonOperator op -> {
        if ((op == ValueComparisonOperator.IN || op == ValueComparisonOperator.NIN)) {
          checkListSize(op.getOperator(), (List<?>) value);
        }
        yield operator(path, op.getOperator(), literal(value));
      }
      case ElementComparisonOperator op -> operator(path, op.getOperator(), literal(value));
      case ArrayComparisonOperator op ->
          switch (op) {
            case ALL -> {
              checkListSize(op.getOperator(), (List<?>) value);
              yield operator(path, "$all", literal(value));
            }
            case NOTANY -> {
              checkListSize("$all", (List<?>) value);
              yield not(operator(path, "$all", literal(value)));
            }
            case SIZE -> {
              // a negated $size comes as a negative number, and as `true` for size 0
              if (value instanceof Boolean) {
                yield not(operator(path, "$size", NODES.numberNode(0)));
              }
              int size = ((BigDecimal) value).intValue();
              ObjectNode node = operator(path, "$size", NODES.numberNode(Math.abs(size)));
              yield size < 0 ? not(node) : node;
            }
          };
      default ->
          throw FilterException.Code.FILTER_UNSUPPORTED_OPERATOR.get(
              Map.of("message", "filter operator '%s'".formatted(operation.operator())));
    };
  }

  private static void checkListSize(String operator, List<?> values) {
    if (values.size() > MAX_LIST_VALUES) {
      throw FilterException.Code.FILTER_INVALID_EXPRESSION.get(
          Map.of(
              "message",
              "'%s' operator must have at most %d values".formatted(operator, MAX_LIST_VALUES)));
    }
  }

  private static ObjectNode operator(String path, String operator, JsonNode operand) {
    ObjectNode node = NODES.objectNode();
    node.putObject(path).set(operator, operand);
    return node;
  }

  private static ObjectNode not(ObjectNode filter) {
    ObjectNode node = NODES.objectNode();
    node.set("$not", filter);
    return node;
  }

  private static ObjectNode logical(String operator, List<ObjectNode> filters) {
    ObjectNode node = NODES.objectNode();
    node.putArray(operator).addAll(filters);
    return node;
  }

  private static boolean isConstant(ObjectNode filter, String operator) {
    return filter.size() == 1 && filter.path(operator).isArray() && filter.get(operator).isEmpty();
  }

  /**
   * The key of a document as the index reads it in a condition on {@code _id}: a string that holds
   * the CQL literal of the partition key, a tuple of the type of the id and its text.
   */
  static JsonNode idLiteral(DocumentId id) {
    return NODES.textNode("(%d, '%s')".formatted(id.typeId(), id.asDBKey().replace("'", "''")));
  }

  static JsonNode literal(Object value) {
    if (value instanceof DocumentId id) {
      return idLiteral(id);
    }
    return switch (value) {
      case null -> NODES.nullNode();
      case String s -> NODES.textNode(s);
      case Boolean b -> NODES.booleanNode(b);
      case BigDecimal number -> {
        if (Double.isInfinite(number.doubleValue())) {
          throw FilterException.Code.FILTER_INVALID_EXPRESSION.get(
              Map.of("message", "number is outside the range of a double: " + number));
        }
        yield NODES.numberNode(number);
      }
      case Date date -> NODES.objectNode().put("$date", date.getTime());
      case List<?> list -> {
        ArrayNode array = NODES.arrayNode(list.size());
        list.forEach(element -> array.add(literal(element)));
        yield array;
      }
      case Map<?, ?> map -> {
        ObjectNode object = NODES.objectNode();
        map.forEach((name, member) -> object.set((String) name, literal(member)));
        yield object;
      }
      default ->
          throw FilterException.Code.FILTER_UNSUPPORTED_DATA_TYPE.get(
              Map.of(
                  "message",
                  "value of type %s in a filter on a JSON index collection"
                      .formatted(value.getClass().getSimpleName())));
    };
  }

  /** The index refuses deeper or larger filters with its own error: refuse them here. */
  private static void checkLimits(ObjectNode filter) {
    int[] objects = {0, 0};
    int depth = depth(filter, objects);
    if (objects[1] > MAX_CONDITIONS) {
      throw FilterException.Code.FILTER_INVALID_EXPRESSION.get(
          Map.of(
              "message",
              "filter has %d conditions, at most %d are supported"
                  .formatted(objects[1], MAX_CONDITIONS)));
    }
    if (depth > MAX_DEPTH) {
      throw FilterException.Code.FILTER_INVALID_EXPRESSION.get(
          Map.of(
              "message",
              "filter has %d nested logical operators, at most %d are supported"
                  .formatted(depth, MAX_DEPTH)));
    }
    if (objects[0] > MAX_FILTER_OBJECTS) {
      throw FilterException.Code.FILTER_INVALID_EXPRESSION.get(
          Map.of(
              "message",
              "filter has %d nested filters, at most %d are supported"
                  .formatted(objects[0], MAX_FILTER_OBJECTS)));
    }
  }

  private static int depth(JsonNode filter, int[] objects) {
    objects[0]++;
    int depth = 0;
    for (String operator : List.of("$and", "$or")) {
      for (JsonNode member : filter.path(operator)) {
        depth = Math.max(depth, 1 + depth(member, objects));
      }
    }
    if (filter.has("$not")) {
      depth = Math.max(depth, 1 + depth(filter.get("$not"), objects));
    } else if (!filter.has("$and") && !filter.has("$or")) {
      objects[1]++;
    }
    return depth;
  }
}
