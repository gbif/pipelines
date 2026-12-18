package org.gbif.pipelines.spark.util;

import static org.apache.spark.sql.functions.col;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Type;
import org.apache.spark.SparkThrowable;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.MapType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import scala.Tuple2;

/**
 * Reads parquet directories written by different schema versions. Spark merges the fields added by
 * a newer version, but not a field widened from float to double (e.g. geologicalContext.range,
 * pipelines#1455): the read fails with CANNOT_MERGE_SCHEMAS, and the parquet readers of Spark 3.5
 * can't read a float as a double either. Then the directories are read in groups of the same float
 * fields with the merged schema of all of them, those widened to double, and the groups unioned by
 * name.
 *
 * <p>Only the fields of nested structs are widened, not those inside arrays or maps.
 */
@Slf4j
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class MixedSchemaReader {

  static final String CANNOT_MERGE_SCHEMAS = "CANNOT_MERGE_SCHEMAS";

  public static Dataset<Row> read(SparkSession spark, String... paths) {
    try {
      return merged(spark, paths);
    } catch (Exception e) {
      if (!isMergeFailure(e)) {
        throw e;
      }
      log.warn("Can't merge the schemas of the documents, widening their float fields", e);
      return widened(spark, paths, e);
    }
  }

  private static Dataset<Row> merged(SparkSession spark, String... paths) {
    return spark.read().option("mergeSchema", "true").parquet(paths);
  }

  static boolean isMergeFailure(Throwable e) {
    for (Throwable t = e; t != null; t = t.getCause()) {
      if (t instanceof SparkThrowable st && CANNOT_MERGE_SCHEMAS.equals(st.getErrorClass())) {
        return true;
      }
    }
    return false;
  }

  private static Dataset<Row> widened(SparkSession spark, String[] paths, Exception mergeFailure) {
    Map<String, Map<String, String>> types = floatingPointTypes(spark, paths);
    Set<String> widenedFields = conflicting(types.values());
    if (widenedFields.isEmpty()) {
      throw new IllegalStateException("No float field to widen", mergeFailure);
    }

    Map<Set<String>, List<String>> groups = new LinkedHashMap<>();
    for (String path : paths) {
      Set<String> floats =
          types.getOrDefault(path, Map.of()).entrySet().stream()
              .filter(e -> PrimitiveTypeName.FLOAT.name().equals(e.getValue()))
              .map(Map.Entry::getKey)
              .filter(widenedFields::contains)
              .collect(Collectors.toCollection(TreeSet::new));
      groups.computeIfAbsent(floats, k -> new ArrayList<>()).add(path);
    }
    groups.forEach(
        (floats, group) ->
            log.info("Reading {} directories widening the float fields {}", group.size(), floats));

    // The groups can differ in more than the widened fields, e.g. a field added to the structs of a
    // map, which unionByName can't fill in. Each group is read with the merged schema of all the
    // groups instead (with its float fields kept as float), so their schemas are the same once
    // widened.
    StructType target =
        groups.values().stream()
            .map(group -> merged(spark, group.toArray(String[]::new)).schema())
            .reduce((a, b) -> (StructType) mergeTypes(a, b))
            .orElseThrow();

    return groups.entrySet().stream()
        .map(
            g -> {
              StructType schema = target;
              for (String field : g.getKey()) {
                schema = withType(schema, field, DataTypes.FloatType);
              }
              Dataset<Row> group =
                  spark.read().schema(schema).parquet(g.getValue().toArray(String[]::new));
              return widen(group, g.getKey());
            })
        .reduce((a, b) -> a.unionByName(b, true))
        .orElseThrow();
  }

  /**
   * Merges two schemas: the fields of both structs, also those of structs in arrays and maps, and
   * float with double as double.
   */
  static DataType mergeTypes(DataType a, DataType b) {
    if (isFloatingPoint(a) && isFloatingPoint(b)) {
      return a.equals(DataTypes.FloatType) && b.equals(DataTypes.FloatType)
          ? DataTypes.FloatType
          : DataTypes.DoubleType;
    }
    if (a instanceof StructType sa && b instanceof StructType sb) {
      Map<String, StructField> fields = new LinkedHashMap<>();
      for (StructField f : sa.fields()) {
        fields.put(f.name(), f);
      }
      for (StructField f : sb.fields()) {
        fields.merge(
            f.name(),
            f,
            (x, y) ->
                new StructField(
                    x.name(),
                    mergeTypes(x.dataType(), y.dataType()),
                    x.nullable() || y.nullable(),
                    x.metadata()));
      }
      return new StructType(fields.values().toArray(StructField[]::new));
    }
    if (a instanceof ArrayType aa && b instanceof ArrayType ab) {
      return new ArrayType(
          mergeTypes(aa.elementType(), ab.elementType()), aa.containsNull() || ab.containsNull());
    }
    if (a instanceof MapType ma && b instanceof MapType mb) {
      return new MapType(
          mergeTypes(ma.keyType(), mb.keyType()),
          mergeTypes(ma.valueType(), mb.valueType()),
          ma.valueContainsNull() || mb.valueContainsNull());
    }
    if (a.equals(b)) {
      return a;
    }
    throw new IllegalStateException("Can't merge the types " + a.sql() + " and " + b.sql());
  }

  private static boolean isFloatingPoint(DataType t) {
    return t.equals(DataTypes.FloatType) || t.equals(DataTypes.DoubleType);
  }

  /** Sets the type of a field, a dotted path of nested structs */
  static StructType withType(StructType schema, String field, DataType type) {
    int dot = field.indexOf('.');
    String name = dot < 0 ? field : field.substring(0, dot);
    StructField[] fields = schema.fields().clone();
    for (int i = 0; i < fields.length; i++) {
      StructField f = fields[i];
      if (f.name().equals(name)) {
        DataType t =
            dot < 0 ? type : withType((StructType) f.dataType(), field.substring(dot + 1), type);
        fields[i] = new StructField(f.name(), t, f.nullable(), f.metadata());
      }
    }
    return new StructType(fields);
  }

  /** Casts the given fields, dotted paths of nested structs, to double */
  static Dataset<Row> widen(Dataset<Row> dataset, Set<String> fields) {
    for (String field : fields) {
      int dot = field.indexOf('.');
      if (dot < 0) {
        dataset = dataset.withColumn(field, col(field).cast(DataTypes.DoubleType));
      } else {
        String top = field.substring(0, dot);
        dataset =
            dataset.withColumn(
                top,
                col(top)
                    .withField(field.substring(dot + 1), col(field).cast(DataTypes.DoubleType)));
      }
    }
    return dataset;
  }

  /** The fields that are float in some directories and double in others */
  static Set<String> conflicting(Iterable<Map<String, String>> types) {
    Map<String, Set<String>> byField = new TreeMap<>();
    types.forEach(
        t -> t.forEach((f, type) -> byField.computeIfAbsent(f, k -> new TreeSet<>()).add(type)));
    return byField.entrySet().stream()
        .filter(e -> e.getValue().size() > 1)
        .map(Map.Entry::getKey)
        .collect(Collectors.toCollection(TreeSet::new));
  }

  /** The float and double fields of each directory, read from a footer on the executors */
  private static Map<String, Map<String, String>> floatingPointTypes(
      SparkSession spark, String[] paths) {
    Map<String, String> conf = new HashMap<>();
    spark.sparkContext().hadoopConfiguration().forEach(e -> conf.put(e.getKey(), e.getValue()));
    int slices = Math.max(1, Math.min(paths.length, spark.sparkContext().defaultParallelism()));
    return new HashMap<>(
        JavaSparkContext.fromSparkContext(spark.sparkContext())
            .parallelize(Arrays.asList(paths), slices)
            .mapToPair(p -> new Tuple2<>(p, floatingPointTypes(p, conf)))
            .collectAsMap());
  }

  static Map<String, String> floatingPointTypes(String dir, Map<String, String> conf)
      throws IOException {
    Configuration hadoopConf = new Configuration(false);
    conf.forEach(hadoopConf::set);
    Path path = new Path(dir);
    FileSystem fs = path.getFileSystem(hadoopConf);
    for (FileStatus status : fs.listStatus(path)) {
      String name = status.getPath().getName();
      if (status.isFile()
          && status.getLen() > 0
          && !name.startsWith("_")
          && !name.startsWith(".")) {
        try (ParquetFileReader reader =
            ParquetFileReader.open(HadoopInputFile.fromStatus(status, hadoopConf))) {
          Map<String, String> types = new TreeMap<>();
          collect(reader.getFooter().getFileMetaData().getSchema(), "", types);
          return types;
        }
      }
    }
    return Map.of();
  }

  private static void collect(GroupType group, String prefix, Map<String, String> types) {
    for (Type field : group.getFields()) {
      if (field.isRepetition(Type.Repetition.REPEATED)) {
        continue;
      }
      String name = prefix + field.getName();
      if (field.isPrimitive()) {
        PrimitiveTypeName type = field.asPrimitiveType().getPrimitiveTypeName();
        if (type == PrimitiveTypeName.FLOAT || type == PrimitiveTypeName.DOUBLE) {
          types.put(name, type.name());
        }
      } else if (field.getLogicalTypeAnnotation() == null) {
        // a struct, lists and maps are annotated
        collect(field.asGroupType(), name + ".", types);
      }
    }
  }
}
