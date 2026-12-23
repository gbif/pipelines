package org.gbif.pipelines.connect;

import static org.apache.spark.sql.functions.call_udf;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.sha2;
import static org.apache.spark.sql.functions.size;

import java.util.Arrays;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.gbif.pipelines.core.config.model.WsConfig;
import org.gbif.pipelines.core.converters.OccurrenceExtensionConverter;
import org.gbif.pipelines.core.interpreters.metadata.MetadataInterpreter;
import org.gbif.pipelines.core.ws.metadata.MetadataServiceClient;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.MetadataRecord;

/** Interprets the occurrences of a dataset from verbatim Avro to Parquet, on Spark Connect. */
public class InterpretJob {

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
      // Send this jar to the server, for the functions below
      spark.addArtifact(
          InterpretJob.class.getProtectionDomain().getCodeSource().getLocation().toURI());

      interpret(
              spark,
              args.get("input"),
              new LocationUdf(metadata, args.get("geocode")),
              Integer.parseInt(args.getOrDefault("lookupTasks", "200")))
          .write()
          .mode(SaveMode.Overwrite)
          .parquet(args.get("output"));
    } finally {
      spark.close();
    }
  }

  /** One row per occurrence: its id and interpreted location. */
  static Dataset<Row> interpret(
      SparkSession spark, String input, LocationUdf locationUdf, int lookupTasks) {
    spark.udf().register("interpret_location", locationUdf, DataTypes.StringType);
    spark.udf().register("with_id", new WithIdUdf(), DataTypes.StringType);

    Dataset<Row> occurrences =
        spark
            .read()
            .format("avro")
            .load(input)
            .as(Encoders.bean(ExtendedRecord.class))
            .flatMap(
                (FlatMapFunction<ExtendedRecord, ExtendedRecord>)
                    er -> OccurrenceExtensionConverter.toOccurrences(er).iterator(),
                Encoders.bean(ExtendedRecord.class))
            .where(size(col("coreTerms")).gt(0))
            .select(col("id"), LocationUdf.terms().as("terms"))
            .withColumn("key", sha2(col("terms"), 256));

    // Interpret each distinct location once, then join it to its records
    Dataset<Row> locations =
        occurrences
            .select("key", "terms")
            .distinct()
            .repartition(lookupTasks, col("key"))
            .select(col("key"), call_udf("interpret_location", col("terms")).as("location"));

    return occurrences
        .join(locations, "key")
        .select(col("id"), call_udf("with_id", col("location"), col("id")).as("location"));
  }
}
