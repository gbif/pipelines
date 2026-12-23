package org.gbif.pipelines.connect;

import static org.apache.spark.sql.functions.call_udf;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.concat;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.sha2;
import static org.apache.spark.sql.functions.struct;
import static org.apache.spark.sql.functions.to_json;
import static org.apache.spark.sql.functions.when;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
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

/** Interprets the occurrences of a dataset from verbatim Avro to Parquet, on Spark Connect. */
public class InterpretJob {

  /** Lookups done by one task, so that few are repeated if it fails. */
  private static final int LOOKUPS_PER_TASK = 10_000;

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

    SparkSession spark = SparkSession.builder().remote(args.get("spark")).getOrCreate();
    try {
      // Enough for the largest datasets. Spark merges those that turn out small.
      spark.conf().set("spark.sql.shuffle.partitions", args.getOrDefault("partitions", "4000"));

      // Send this jar to the server, for the functions below
      spark.addArtifact(
          InterpretJob.class.getProtectionDomain().getCodeSource().getLocation().toURI());

      Map<String, String> countryChecklists =
          list(args.get("countryChecklists")).stream()
              .map(c -> c.split(":"))
              .collect(Collectors.toMap(c -> c[0], c -> c[1]));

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
      spark.udf().register("with_id", new WithIdUdf(), DataTypes.StringType);

      interpret(
              spark,
              args.get("input"),
              new Terms(metadata, Vocabularies.download(args.get("vocabularies"))),
              args.get("output") + "-stages/")
          .write()
          .mode(SaveMode.Overwrite)
          .parquet(args.get("output"));
    } finally {
      spark.close();
    }
  }

  private static List<String> list(String arg) {
    return arg == null || arg.isEmpty() ? List.of() : List.of(arg.split(","));
  }

  /**
   * One row per occurrence: its id and the interpreted records. Each stage is written to Parquet,
   * so that no lookup is repeated by a later stage or if an executor is lost.
   */
  static Dataset<Row> interpret(SparkSession spark, String input, Terms terms, String stages) {
    Dataset<Row> records =
        save(
            spark
                .read()
                .format("avro")
                .load(input)
                .as(Encoders.bean(ExtendedRecord.class))
                .flatMap(terms, Encoders.bean(Occurrence.class))
                .toDF(),
            stages + "records");

    Dataset<Row> geocodes = lookup(records, "geocode", stages + "geocodes", "geocodeTerms");
    Dataset<Row> located =
        save(
            join(records, geocodes, "geocodeTerms")
                .withColumn(
                    "l", call_udf("interpret_location", col("locationTerms"), col("result")))
                .select(
                    "id",
                    "parentId",
                    "taxonTerms",
                    "grscicollTerms",
                    "basic",
                    "temporal",
                    "multimedia",
                    "dnaDerivedData",
                    "l.location",
                    "l.countryChecklist"),
            stages + "located");

    String[] taxon = {"taxonTerms", "countryChecklist"};
    Dataset<Row> taxa = lookup(located, "interpret_taxonomy", stages + "taxa", taxon);
    Dataset<Row> matched = join(located, taxa, taxon).withColumnRenamed("result", "taxon");

    Dataset<Row> grscicoll =
        lookup(records, "interpret_grscicoll", stages + "grscicoll", "grscicollTerms");
    return join(matched, grscicoll, "grscicollTerms")
        .select(
            col("id"),
            col("basic"),
            col("temporal"),
            col("multimedia"),
            col("dnaDerivedData"),
            call_udf("with_id", col("location"), col("id"), col("parentId")).as("location"),
            call_udf("with_id", col("taxon"), col("id"), col("parentId")).as("taxon"),
            col("result").as("grscicoll"));
  }

  /** Calls a function once for each distinct set of inputs: rows of a key and the result. */
  private static Dataset<Row> lookup(
      Dataset<Row> records, String function, String path, String... inputs) {
    Dataset<Row> distinct =
        save(
            records
                .where(col(inputs[0]).isNotNull())
                .select(columns(inputs))
                .distinct()
                .withColumn("key", key(inputs)),
            path + "-distinct");
    int tasks = (int) Math.max(MIN_LOOKUP_TASKS, distinct.count() / LOOKUPS_PER_TASK);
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
        when(col(inputs[0]).isNotNull(), key(inputs)).otherwise(concat(lit("~"), col("id")));
    return records.withColumn("key", key).join(lookup, new String[] {"key"}, "left").drop("key");
  }

  private static Column key(String... inputs) {
    return sha2(to_json(struct(columns(inputs))), 256);
  }

  private static Column[] columns(String... names) {
    return Arrays.stream(names).map(functions::col).toArray(Column[]::new);
  }

  private static Dataset<Row> save(Dataset<Row> rows, String path) {
    rows.write().mode(SaveMode.Overwrite).parquet(path);
    return rows.sparkSession().read().parquet(path);
  }
}
