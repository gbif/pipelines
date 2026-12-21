package org.gbif.pipelines.spark.export;

import static org.apache.spark.sql.functions.col;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.StructType;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.io.avro.MetadataRecord;
import org.gbif.pipelines.spark.export.ExportTerms.ExtensionTableDef;
import org.gbif.pipelines.spark.pojo.Event;
import org.gbif.pipelines.spark.pojo.Occurrence;
import org.gbif.pipelines.spark.schema.ParquetSchemas;

/**
 * The published schemas of the Parquet export, one per table, derived from the code that writes
 * them so they are exactly what is written. They are checked in under
 *
 * <pre>
 *   src/main/resources/schemas/parquet_export/&lt;version&gt;/occurrence/&lt;table&gt;.parquet-schema.txt
 *   src/main/resources/schemas/parquet_export/&lt;version&gt;/event/&lt;table&gt;.parquet-schema.txt
 *   src/main/resources/schemas/parquet_export/&lt;version&gt;/&lt;export&gt;/extensions/&lt;extension&gt;.parquet-schema.txt
 * </pre>
 *
 * with a {@code .spark-schema.json} beside each, and {@code ExportSchemasTest} fails when they
 * differ from the code. Run {@link #main} to write them after a change, with a new {@link
 * ParquetExport#VERSION}.
 *
 * <p>The occurrence table has one group of {@code <prefix>_*} columns per classification
 * configured; the published schema shows the group for {@link #EXAMPLE_CLASSIFICATIONS}.
 */
public final class ExportSchemas {

  /** The classifications of the published occurrence schema: the GBIF backbone as gbif_. */
  public static final Map<String, String> EXAMPLE_CLASSIFICATIONS =
      Map.of("d7dddbf4-2cf0-4f39-9b2a-bb099caae36c", "gbif");

  public static final String RESOURCE_ROOT = "schemas/parquet_export";

  private ExportSchemas() {}

  /** Table -> schema of the occurrence export, every known extension included. */
  public static Map<String, StructType> occurrenceSchemas(
      SparkSession spark, Map<String, String> classifications) {
    Dataset<Occurrence> occurrences = spark.emptyDataset(Encoders.bean(Occurrence.class));
    Dataset<Row> source = ParquetExport.occurrenceSource(occurrences);
    Map<String, StructType> schemas = new LinkedHashMap<>();
    schemas.put(ParquetExport.OCCURRENCE, occurrenceSchema(spark, occurrences, classifications));
    schemas.put(
        ParquetExport.VERBATIM,
        ParquetExport.verbatimTable(source, ParquetExport.GBIF_ID, ExportTerms.OCCURRENCE)
            .schema());
    schemas.put(
        ParquetExport.MULTIMEDIA,
        ParquetExport.itemsTable(source, ParquetExport.GBIF_ID, "multimedia.multimediaItems")
            .schema());
    putExtensions(schemas, source, ParquetExport.GBIF_ID, ExportTerms.OCCURRENCE);
    return schemas;
  }

  private static StructType occurrenceSchema(
      SparkSession spark, Dataset<Occurrence> occurrences, Map<String, String> classifications) {
    PipelinesConfig config = new PipelinesConfig();
    config.getTableBuildConfig().setClassifications(classifications);
    return ParquetExport.occurrenceTable(
            config, occurrences, MetadataRecord.newBuilder().setDatasetKey("").build())
        .schema();
  }

  /** Table -> schema of the event export, every known extension included. */
  public static Map<String, StructType> eventSchemas(SparkSession spark) {
    Dataset<Event> events = spark.emptyDataset(Encoders.bean(Event.class));
    Dataset<Row> source = events.toDF().withColumn(ParquetExport.EVENT_ID, col("id"));
    Map<String, StructType> schemas = new LinkedHashMap<>();
    schemas.put(
        ParquetExport.EVENT,
        ParquetExport.eventTable(events, MetadataRecord.newBuilder().setDatasetKey("").build())
            .schema());
    schemas.put(
        ParquetExport.VERBATIM,
        ParquetExport.verbatimTable(source, ParquetExport.EVENT_ID, ExportTerms.EVENT).schema());
    schemas.put(
        ParquetExport.MULTIMEDIA,
        ParquetExport.itemsTable(source, ParquetExport.EVENT_ID, "multimedia.multimediaItems")
            .schema());
    schemas.put(
        ParquetExport.HUMBOLDT,
        ParquetExport.itemsTable(source, ParquetExport.EVENT_ID, "humboldt.humboldtItems")
            .schema());
    schemas.put(ParquetExport.TAXON_COVERAGE, ParquetExport.taxonCoverageTable(source).schema());
    putExtensions(schemas, source, ParquetExport.EVENT_ID, ExportTerms.EVENT);
    return schemas;
  }

  private static void putExtensions(
      Map<String, StructType> schemas, Dataset<Row> source, String key, ExportTerms terms) {
    Dataset<Row> rows = ParquetExport.extensionRows(source, key);
    for (ExtensionTableDef def : terms.extensions) {
      schemas.put(def.directory, ParquetExport.extensionTable(rows, key, def).schema());
    }
  }

  /** Path of a checked-in schema file, relative to the classpath root. */
  public static String resourcePath(String export, String table, String suffix) {
    return RESOURCE_ROOT + "/" + ParquetExport.VERSION + "/" + export + "/" + table + suffix;
  }

  /** Writes the schemas into the source tree. Usage: {@code ExportSchemas [resourcesRoot]}. */
  public static void main(String[] args) throws IOException {
    Path root = Paths.get(args.length > 0 ? args[0] : "src/main/resources");
    SparkSession spark =
        SparkSession.builder().master("local[1]").appName("export-schemas").getOrCreate();
    try {
      write(root, ParquetExport.OCCURRENCE, occurrenceSchemas(spark, EXAMPLE_CLASSIFICATIONS));
      write(root, ParquetExport.EVENT, eventSchemas(spark));
    } finally {
      spark.stop();
    }
  }

  private static void write(Path root, String export, Map<String, StructType> schemas)
      throws IOException {
    for (Map.Entry<String, StructType> e : schemas.entrySet()) {
      Path message =
          root.resolve(resourcePath(export, e.getKey(), ParquetSchemas.PARQUET_SCHEMA_SUFFIX));
      Path sparkJson =
          root.resolve(resourcePath(export, e.getKey(), ParquetSchemas.SPARK_SCHEMA_SUFFIX));
      Files.createDirectories(message.getParent());
      Files.writeString(
          message,
          ParquetSchemas.toParquetMessage(ParquetExport.messageName(e.getKey()), e.getValue()),
          StandardCharsets.UTF_8);
      Files.writeString(
          sparkJson,
          DataType.fromJson(e.getValue().json()).prettyJson() + "\n",
          StandardCharsets.UTF_8);
      System.out.printf("Wrote %s%n", message);
    }
  }
}
