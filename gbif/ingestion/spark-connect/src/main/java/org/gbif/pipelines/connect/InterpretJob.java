package org.gbif.pipelines.connect;

import static org.apache.spark.sql.functions.call_udf;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.concat;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.monotonically_increasing_id;
import static org.apache.spark.sql.functions.sha2;
import static org.apache.spark.sql.functions.struct;
import static org.apache.spark.sql.functions.to_json;
import static org.apache.spark.sql.functions.when;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.spark.api.java.function.FilterFunction;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.gbif.pipelines.core.config.model.WsConfig;
import org.gbif.pipelines.core.interpreters.metadata.MetadataInterpreter;
import org.gbif.pipelines.core.ws.metadata.MetadataServiceClient;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.MetadataRecord;
import org.gbif.pipelines.io.avro.OccurrenceHdfsRecord;
import org.gbif.pipelines.io.avro.event.EventHdfsRecord;

/**
 * Interprets the occurrences and events of a dataset from verbatim Avro to Parquet, on Spark
 * Connect or as a normal Spark job.
 */
public class InterpretJob {

  /** Lookups done by one task, so that few are repeated if it fails. */
  private static final int LOOKUPS_PER_TASK = 10_000;

  /** Matching a name takes far longer than other lookups. */
  private static final int NAMES_PER_TASK = 250;

  private static final int MIN_LOOKUP_TASKS = 8;

  public static void main(String[] argv) throws Exception {
    Map<String, String> args =
        Arrays.stream(argv)
            .map(a -> a.replaceFirst("^--", "").split("=", 2))
            .collect(Collectors.toMap(a -> a[0], a -> a[1]));

    WsConfig registry = new WsConfig();
    registry.setWsUrl(args.get("registry"));
    MetadataRecord metadata =
        MetadataInterpreter.interpret(
            MetadataServiceClient.create(registry),
            args.get("dataset"),
            Integer.valueOf(args.get("attempt")),
            MetadataRecord.newBuilder().setId(args.get("dataset")).build());

    SparkSession spark = session(args.get("spark"));
    try {
      // Enough for the largest datasets. Spark merges those that turn out small.
      spark.conf().set("spark.sql.shuffle.partitions", args.getOrDefault("partitions", "4000"));

      Map<String, String> countryChecklists = map(args.get("countryChecklists"));

      GeocodeClient geocoder = new GeocodeClient(args.get("geocode"));
      MatchClient matcher = new MatchClient(args.get("match"));
      spark
          .udf()
          .register(
              "geocode",
              new GeocodeUdf(metadata, countryChecklists, geocoder),
              DataTypes.StringType);
      spark
          .udf()
          .register(
              "interpret_location",
              new LocationUdf(metadata, countryChecklists, geocoder),
              StructType.fromDDL(LocationUdf.RESULT));
      spark
          .udf()
          .register(
              "interpret_taxonomy",
              new TaxonomyUdf(list(args.get("checklists")), matcher),
              DataTypes.StringType);
      spark
          .udf()
          .register(
              "interpret_grscicoll",
              new GrscicollUdf(metadata, new GrscicollClient(args.get("grscicoll"))),
              DataTypes.StringType);

      Vocabularies vocabularies = Vocabularies.download(args.get("vocabularies"));
      spark
          .udf()
          .register(
              "interpret_humboldt",
              new HumboldtUdf(list(args.get("checklists")), vocabularies, matcher),
              DataTypes.StringType);

      if (args.containsKey("events")) {
        Dataset<Row> events =
            interpretEvents(
                spark,
                args.get("input"),
                new EventTerms(vocabularies),
                args.get("events") + "-stages/");
        describe(spark, "event table");
        events
            .map(new EventTable(metadata), Encoders.bean(EventHdfsRecord.class))
            .write()
            .option("compression", "zstd")
            .mode(SaveMode.Overwrite)
            .parquet(args.get("events"));
      }

      Dataset<Row> interpreted =
          interpret(
              spark,
              args.get("input"),
              new Terms(metadata, vocabularies),
              args.get("output") + "-stages/");
      Dataset<Row> table =
          interpreted
              .map(new FlatTable(metadata), Encoders.bean(OccurrenceHdfsRecord.class))
              .toDF();
      describe(spark, "occurrence table");
      FlatTable.withClassifications(table, map(args.get("classifications")))
          .write()
          .option("compression", "zstd")
          .mode(SaveMode.Overwrite)
          .parquet(args.get("output"));
    } finally {
      spark.close();
    }
  }

  /**
   * On the given Spark Connect server, or if none, as submitted by spark-submit. This is compiled
   * with the Spark Connect client, but a submitted job runs with the same classes of Spark itself.
   * Those don't have remote and addArtifact, so they can only be called for a server.
   */
  private static SparkSession session(String server) throws Exception {
    if (server == null) {
      return SparkSession.builder().getOrCreate();
    }
    SparkSession spark = SparkSession.builder().remote(server).getOrCreate();
    // Send this jar to the server, for the functions
    spark.addArtifact(
        InterpretJob.class.getProtectionDomain().getCodeSource().getLocation().toURI());
    return spark;
  }

  private static List<String> list(String arg) {
    return arg == null || arg.isEmpty() ? List.of() : List.of(arg.split(","));
  }

  /** From key:value,key:value in the same order. */
  private static Map<String, String> map(String arg) {
    Map<String, String> map = new LinkedHashMap<>();
    list(arg).stream().map(e -> e.split(":")).forEach(e -> map.put(e[0], e[1]));
    return map;
  }

  /**
   * One row per occurrence, of the interpreted records. Each stage is written to Parquet, so that
   * no lookup is repeated by a later stage or if an executor is lost.
   */
  static Dataset<Row> interpret(SparkSession spark, String input, Terms terms, String stages) {
    Dataset<Row> records =
        save(
            read(spark, input)
                .flatMap(terms, Encoders.bean(Occurrence.class))
                .withColumn("row", monotonically_increasing_id()),
            stages + "records");

    Dataset<Row> located =
        locate(
            records,
            stages,
            "row",
            "l.location",
            "l.countryChecklist",
            "taxonTerms",
            "grscicollTerms");

    String[] taxon = {"taxonTerms", "countryChecklist"};
    Dataset<Row> taxa =
        lookup(located, "interpret_taxonomy", NAMES_PER_TASK, stages + "taxa", taxon);
    Dataset<Row> grscicoll =
        lookup(
            records,
            "interpret_grscicoll",
            LOOKUPS_PER_TASK,
            stages + "grscicoll",
            "grscicollTerms");

    // The large columns are only added here, so that the joins above don't move them
    Dataset<Row> matched =
        join(
                join(located, taxa, taxon).withColumnRenamed("result", "taxon"),
                grscicoll,
                "grscicollTerms")
            .select(col("row"), col("location"), col("taxon"), col("result").as("grscicoll"));
    return records
        .select("row", "verbatim", "basic", "temporal", "multimedia", "dnaDerivedData")
        .join(matched, "row");
  }

  /** One row per event, of the interpreted records. */
  static Dataset<Row> interpretEvents(
      SparkSession spark, String input, EventTerms terms, String stages) {
    Dataset<Row> records =
        save(
            read(spark, input)
                .filter((FilterFunction<ExtendedRecord>) er -> !er.getCoreTerms().isEmpty())
                .map(terms, Encoders.bean(Event.class))
                .withColumn("row", monotonically_increasing_id()),
            stages + "records");

    Dataset<Row> located = locate(records, stages, "row", "l.location", "humboldtTerms", "eventId");
    Dataset<Row> humboldt =
        lookup(records, "interpret_humboldt", NAMES_PER_TASK, stages + "humboldt", "humboldtTerms");
    Dataset<Row> matched =
        join(located, humboldt, "humboldtTerms")
            .join(Lineage.of(records, stages + "lineage"), new String[] {"eventId"}, "left")
            .select(
                col("row"),
                col("location"),
                col("result").as("humboldt"),
                col("lineage"),
                col("hasCycle"));
    return records
        .select("row", "verbatim", "eventCore", "temporal", "multimedia")
        .join(matched, "row");
  }

  private static Dataset<ExtendedRecord> read(SparkSession spark, String input) {
    return spark.read().format("avro").load(input).as(Encoders.bean(ExtendedRecord.class));
  }

  /** The given columns of the records and of l, their interpreted location. */
  private static Dataset<Row> locate(Dataset<Row> records, String stages, String... columns) {
    Dataset<Row> geocodes =
        lookup(records, "geocode", LOOKUPS_PER_TASK, stages + "geocodes", "geocodeTerms");
    return save(
        join(records, geocodes, "geocodeTerms")
            .withColumn("l", call_udf("interpret_location", col("locationTerms"), col("result")))
            .select(columns(columns)),
        stages + "located");
  }

  /** Calls a function once for each distinct set of inputs: rows of a key and the result. */
  private static Dataset<Row> lookup(
      Dataset<Row> records, String function, int perTask, String path, String... inputs) {
    Dataset<Row> distinct =
        save(
            records
                .where(col(inputs[0]).isNotNull())
                .select(columns(inputs))
                .distinct()
                .withColumn("key", key(inputs)),
            path + "-distinct");
    int tasks = (int) Math.max(MIN_LOOKUP_TASKS, distinct.count() / perTask);
    return save(
        distinct
            .repartition(tasks)
            .select(col("key"), call_udf(function, columns(inputs)).as("result")),
        path);
  }

  /** Adds the result of a lookup to the records; null if they had no input for it. */
  private static Dataset<Row> join(Dataset<Row> records, Dataset<Row> lookup, String... inputs) {
    // Many records may have no input: a key of their own spreads them over the partitions
    Column key =
        when(col(inputs[0]).isNotNull(), key(inputs)).otherwise(concat(lit("~"), col("row")));
    return records.withColumn("key", key).join(lookup, new String[] {"key"}, "left").drop("key");
  }

  private static Column key(String... inputs) {
    return sha2(to_json(struct(columns(inputs))), 256);
  }

  private static Column[] columns(String... names) {
    return Arrays.stream(names).map(functions::col).toArray(Column[]::new);
  }

  /**
   * Names the next jobs in the Spark UI. Only a submitted job can: a Spark Connect server uses its
   * own descriptions, and its client has no SparkContext to compile this with.
   */
  private static void describe(SparkSession spark, String step) {
    try {
      Object context = spark.getClass().getMethod("sparkContext").invoke(spark);
      context.getClass().getMethod("setJobDescription", String.class).invoke(context, step);
    } catch (ReflectiveOperationException e) {
      // On Spark Connect
    }
  }

  static Dataset<Row> save(Dataset<Row> rows, String path) {
    describe(rows.sparkSession(), path.substring(path.lastIndexOf('/') + 1));
    rows.write().mode(SaveMode.Overwrite).parquet(path);
    return rows.sparkSession().read().parquet(path);
  }
}
