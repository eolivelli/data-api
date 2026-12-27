package io.stargate.sgv2.jsonapi.service.schema.collections;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.datastax.oss.driver.api.core.metadata.schema.ColumnMetadata;
import com.datastax.oss.driver.api.core.metadata.schema.TableMetadata;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.TupleType;
import com.datastax.oss.driver.api.querybuilder.SchemaBuilder;
import com.fasterxml.jackson.core.JacksonException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.stargate.sgv2.jsonapi.config.constants.TableCommentConstants;
import io.stargate.sgv2.jsonapi.service.schema.collections.spec.SuperShreddingMetadata;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * The schema of a collection of the {@link CollectionBackend#JSON_INDEX} backend: the key, the
 * transaction id and the document of the super shredding table, without the shredded columns, and
 * one custom index on the document.
 */
public final class JsonIndexCollectionSchema {

  /** Name of the index class in {@code CREATE CUSTOM INDEX ... USING}. */
  public static final String INDEX_CLASS = "JsonIndex";

  /** Member of the options in the table comment that names the backend. */
  public static final String BACKEND_KEY = "backend";

  public static final String BACKEND_TYPE_KEY = "type";
  public static final String BACKEND_TYPE = "jsonIndex";

  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  private static final Map<CqlIdentifier, DataType> COLUMNS =
      Map.of(
          SuperShreddingMetadata.Identifiers.KEY,
          DataTypes.tupleOf(DataTypes.TINYINT, DataTypes.TEXT),
          SuperShreddingMetadata.Identifiers.TX_ID,
          DataTypes.TIMEUUID,
          SuperShreddingMetadata.Identifiers.DOC_JSON,
          DataTypes.TEXT);

  private JsonIndexCollectionSchema() {}

  /**
   * Whether the table is a collection of this backend: exactly the three columns, and the backend
   * named in the table comment. The index is not tested, so that a collection whose creation
   * stopped between the table and the index is still one, and creating it again completes it.
   */
  public static boolean isCollection(TableMetadata table) {
    if (table == null
        || table.getColumns().size() != COLUMNS.size()
        || !table.getClusteringColumns().isEmpty()
        || table.getPartitionKey().size() != 1
        || !table
            .getPartitionKey()
            .getFirst()
            .getName()
            .equals(SuperShreddingMetadata.Identifiers.KEY)) {
      return false;
    }
    for (var expected : COLUMNS.entrySet()) {
      Optional<ColumnMetadata> column = table.getColumn(expected.getKey());
      if (column.isEmpty() || !sameType(expected.getValue(), column.get().getType())) {
        return false;
      }
    }
    return hasBackendInComment(table);
  }

  private static boolean sameType(DataType expected, DataType actual) {
    if (expected instanceof TupleType expectedTuple) {
      return actual instanceof TupleType actualTuple
          && expectedTuple.getComponentTypes().equals(actualTuple.getComponentTypes());
    }
    return expected.equals(actual);
  }

  private static boolean hasBackendInComment(TableMetadata table) {
    Object comment = table.getOptions().get(CqlIdentifier.fromInternal("comment"));
    if (!(comment instanceof String text) || !text.contains(BACKEND_TYPE)) {
      return false;
    }
    try {
      JsonNode type =
          OBJECT_MAPPER
              .readTree(text)
              .path(TableCommentConstants.TOP_LEVEL_KEY)
              .path(TableCommentConstants.OPTIONS_KEY)
              .path(BACKEND_KEY)
              .path(BACKEND_TYPE_KEY);
      return BACKEND_TYPE.equals(type.asText());
    } catch (JacksonException e) {
      return false;
    }
  }

  /** Adds the backend to the options of a table comment of a collection. */
  public static String commentWithBackend(String comment) {
    try {
      JsonNode root = OBJECT_MAPPER.readTree(comment);
      ObjectNode options =
          (ObjectNode)
              root.path(TableCommentConstants.TOP_LEVEL_KEY)
                  .path(TableCommentConstants.OPTIONS_KEY);
      options.putObject(BACKEND_KEY).put(BACKEND_TYPE_KEY, BACKEND_TYPE);
      return root.toString();
    } catch (JacksonException | ClassCastException e) {
      throw new IllegalArgumentException("Not the table comment of a collection: " + comment, e);
    }
  }

  public static CqlIdentifier indexName(CqlIdentifier table) {
    return CqlIdentifier.fromInternal(
        table.asInternal() + "_" + SuperShreddingMetadata.Names.DOC_JSON);
  }

  public static SimpleStatement createTable(
      CqlIdentifier keyspace, CqlIdentifier table, String comment) {
    return SchemaBuilder.createTable(keyspace, table)
        .ifNotExists()
        .withPartitionKey(
            SuperShreddingMetadata.Identifiers.KEY,
            DataTypes.tupleOf(DataTypes.TINYINT, DataTypes.TEXT))
        .withColumn(SuperShreddingMetadata.Identifiers.TX_ID, DataTypes.TIMEUUID)
        .withColumn(SuperShreddingMetadata.Identifiers.DOC_JSON, DataTypes.TEXT)
        .withComment(comment)
        .build();
  }

  /** Option of the index with its sort paths, separated by commas. */
  public static final String SORT_PATHS_OPTION = "sort_paths";

  /** Options of a path index: a second index on the documents that makes one path a sort path. */
  public static final String PATH_OPTION = "path";

  public static final String SORTABLE_OPTION = "sortable";

  /** The most sort paths an index accepts. */
  public static final int MAX_SORT_PATHS = 64;

  /** Options of the index with the paths it indexes, or leaves out: the indexing of the API. */
  public static final String INDEXED_PATHS_OPTION = "indexed_paths";

  public static final String EXCLUDED_PATHS_OPTION = "excluded_paths";

  /**
   * {@code id_format} makes the index order {@code _id} by value, for ranges and sorts on it.
   *
   * @param sortPaths the paths a sort can run on in the index, in the escaped form of the Data API
   * @param indexedPaths the {@code allow} list of the collection, null or empty for none
   * @param excludedPaths the {@code deny} list of the collection, null or empty for none
   */
  public static SimpleStatement createIndex(
      CqlIdentifier keyspace,
      CqlIdentifier table,
      List<String> sortPaths,
      List<String> indexedPaths,
      List<String> excludedPaths) {
    String options = "'id_format': 'data_api'";
    if (!sortPaths.isEmpty()) {
      options +=
          ", '%s': '%s'"
              .formatted(SORT_PATHS_OPTION, String.join(", ", sortPaths).replace("'", "''"));
    }
    // an empty list indexes everything, as no list: the index refuses an empty option
    if (indexedPaths != null && !indexedPaths.isEmpty()) {
      options += ", '%s': '%s'".formatted(INDEXED_PATHS_OPTION, pathList(indexedPaths));
    } else if (excludedPaths != null && !excludedPaths.isEmpty()) {
      options += ", '%s': '%s'".formatted(EXCLUDED_PATHS_OPTION, pathList(excludedPaths));
    }
    return SimpleStatement.newInstance(
        "CREATE CUSTOM INDEX IF NOT EXISTS %s ON %s.%s (%s) USING '%s' WITH OPTIONS = {%s}"
            .formatted(
                indexName(table).asCql(false),
                keyspace.asCql(false),
                table.asCql(false),
                SuperShreddingMetadata.Identifiers.DOC_JSON.asCql(false),
                INDEX_CLASS,
                options));
  }

  /**
   * The sort paths of the collection, read from the schema: those of its index, then the path of
   * each path index; null when the table has no index yet.
   */
  public static List<String> sortPaths(TableMetadata table) {
    List<String> documentPaths = documentSortPaths(table);
    if (documentPaths == null) {
      return null;
    }
    List<String> sortPaths = new ArrayList<>(documentPaths);
    pathIndexes(table).keySet().stream()
        .filter(path -> !sortPaths.contains(path))
        .forEach(sortPaths::add);
    return List.copyOf(sortPaths);
  }

  /** The sort paths of the index of the collection; null when the table has no index yet. */
  public static List<String> documentSortPaths(TableMetadata table) {
    var index = table.getIndexes().get(indexName(table.getName()));
    if (index == null) {
      return null;
    }
    String paths = index.getOptions().get(SORT_PATHS_OPTION);
    if (paths == null || paths.isBlank()) {
      return List.of();
    }
    return Arrays.stream(paths.split(",")).map(String::trim).toList();
  }

  /** The path indexes of the table that make a path a sort path: path to name of the index. */
  public static Map<String, CqlIdentifier> pathIndexes(TableMetadata table) {
    Map<String, CqlIdentifier> pathIndexes = new LinkedHashMap<>();
    CqlIdentifier documentIndex = indexName(table.getName());
    table
        .getIndexes()
        .forEach(
            (name, index) -> {
              String path = index.getOptions().get(PATH_OPTION);
              if (!name.equals(documentIndex)
                  && path != null
                  && !path.isBlank()
                  && "true".equalsIgnoreCase(index.getOptions().get(SORTABLE_OPTION))) {
                // two indexes with the same path: the index serves the first one
                pathIndexes.putIfAbsent(path.trim(), name);
              }
            });
    return pathIndexes;
  }

  /**
   * The name this API gives the path index of a path: names of indexes are per keyspace and have
   * few characters, so the path is in it as a hash.
   */
  public static CqlIdentifier pathIndexName(CqlIdentifier table, String path) {
    try {
      byte[] hash =
          MessageDigest.getInstance("SHA-256").digest(path.getBytes(StandardCharsets.UTF_8));
      return CqlIdentifier.fromInternal(
          table.asInternal() + "_sort_" + HexFormat.of().formatHex(hash, 0, 8));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  /** Adds a sort path to a collection that has its index; the index builds it in the background. */
  public static SimpleStatement createPathIndex(
      CqlIdentifier keyspace, CqlIdentifier table, String path) {
    return SimpleStatement.newInstance(
        "CREATE CUSTOM INDEX IF NOT EXISTS %s ON %s.%s (%s) USING '%s' WITH OPTIONS = {'%s': '%s', '%s': 'true'}"
            .formatted(
                pathIndexName(table, path).asCql(false),
                keyspace.asCql(false),
                table.asCql(false),
                SuperShreddingMetadata.Identifiers.DOC_JSON.asCql(false),
                INDEX_CLASS,
                PATH_OPTION,
                path.replace("'", "''"),
                SORTABLE_OPTION));
  }

  public static SimpleStatement dropIndex(CqlIdentifier keyspace, CqlIdentifier index) {
    return SimpleStatement.newInstance(
        "DROP INDEX IF EXISTS %s.%s".formatted(keyspace.asCql(false), index.asCql(false)));
  }

  /** One path of a list of paths of the index: see {@link #pathList(List)}. */
  private static String indexPath(String path) {
    // the segments of the path: a dot after an & is part of a name
    List<String> segments = new ArrayList<>();
    var segment = new StringBuilder();
    for (int i = 0; i < path.length(); i++) {
      char c = path.charAt(i);
      if (c == '&' && i + 1 < path.length()) {
        segment.append(c).append(path.charAt(++i));
      } else if (c == '.') {
        segments.add(segment.toString());
        segment.setLength(0);
      } else {
        segment.append(c);
      }
    }
    segments.add(segment.toString());
    return segments.stream()
        .map(
            name -> {
              String escaped = name.replace(",", "&,").replace("*", "&*");
              if (escaped.startsWith(" ")) {
                escaped = "&" + escaped;
              }
              if (escaped.endsWith(" ") && !escaped.endsWith("& ")) {
                escaped = escaped.substring(0, escaped.length() - 1) + "& ";
              }
              return escaped.replace("'", "''");
            })
        .collect(Collectors.joining("."));
  }

  /**
   * A list of paths of the indexing of a collection as an option of the index: separated by commas,
   * {@code *} alone for every path. The paths are escaped as the Data API has them; the index wants
   * {@code &} also before a comma, a {@code *} and a space at the edge of a name.
   */
  static String pathList(List<String> paths) {
    if (paths.size() == 1 && "*".equals(paths.get(0))) {
      return "*";
    }
    return paths.stream()
        .map(JsonIndexCollectionSchema::indexPath)
        .collect(Collectors.joining(", "));
  }
}
