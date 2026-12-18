package org.gbif.pipelines.spark.export;

import static org.apache.spark.sql.functions.array;
import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.concat_ws;
import static org.apache.spark.sql.functions.element_at;
import static org.apache.spark.sql.functions.explode;
import static org.apache.spark.sql.functions.filter;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.map_filter;
import static org.apache.spark.sql.functions.not;
import static org.apache.spark.sql.functions.posexplode;
import static org.apache.spark.sql.functions.size;
import static org.apache.spark.sql.functions.split;
import static org.apache.spark.sql.functions.struct;
import static org.apache.spark.sql.functions.to_json;
import static org.apache.spark.sql.functions.transform;
import static org.apache.spark.sql.functions.udf;
import static org.apache.spark.sql.functions.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.api.java.function.MapFunction;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.expressions.UserDefinedFunction;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.LongType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.storage.StorageLevel;
import org.gbif.pipelines.core.config.model.ParquetExportConfig;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.core.config.model.TableBuildConfig;
import org.gbif.pipelines.core.converters.EventHdfsRecordConverter;
import org.gbif.pipelines.core.converters.OccurrenceHdfsRecordConverter;
import org.gbif.pipelines.io.avro.MetadataRecord;
import org.gbif.pipelines.io.avro.OccurrenceHdfsRecord;
import org.gbif.pipelines.io.avro.event.EventHdfsRecord;
import org.gbif.pipelines.io.avro.json.DerivedMetadataRecord;
import org.gbif.pipelines.spark.Directories;
import org.gbif.pipelines.spark.export.CoRangedWriter.Ranges;
import org.gbif.pipelines.spark.export.CoRangedWriter.WrittenTable;
import org.gbif.pipelines.spark.export.ExportTerms.ExtensionTableDef;
import org.gbif.pipelines.spark.export.ExportTerms.TermColumn;
import org.gbif.pipelines.spark.pojo.Event;
import org.gbif.pipelines.spark.pojo.Occurrence;
import org.gbif.pipelines.spark.schema.ParquetSchemas;
import scala.Tuple2;

/**
 * The flat Parquet export of a dataset attempt: plain Parquet (no structs or maps, see {@link
 * FlatColumns}), one directory per table, every table co-ranged and sorted by the record key (see
 * {@link CoRangedWriter}).
 *
 * <pre>
 *   &lt;attempt&gt;/parquet_export/                 occurrences, keyed and sorted by gbifID
 *     _export.json                           key, key ranges, tables, files and row counts
 *     _SUCCESS                               written last
 *     occurrence/                            the interpreted occurrence, one row per gbifID
 *     verbatim/                              the verbatim core record, one row per gbifID
 *     multimedia/                            the interpreted media items, one row per item
 *     ext_&lt;extension&gt;/                       the verbatim rows of each extension the dataset has,
 *                                            e.g. ext_measurement_or_fact, one row per row
 *     country/&lt;countryCode&gt;/                 for a dataset of more than countrySplitThreshold
 *                                            records, the same tables cut by country, see
 *                                            {@link CountryCuts}
 *   &lt;attempt&gt;/event_parquet_export/           events, keyed and sorted by eventID
 *     _export.json, _SUCCESS
 *     event/                                 the interpreted event, one row per eventID
 *     verbatim/, multimedia/, ext_&lt;extension&gt;/
 *     humboldt/                              the interpreted Humboldt items, one row per item
 *     taxon_coverage/                        the taxa found under the event, one row per taxon and
 *                                            checklist
 * </pre>
 *
 * <p>The occurrence and event tables are the HDFS (download) records of {@link
 * OccurrenceHdfsRecordConverter} and {@link EventHdfsRecordConverter} without their verbatim
 * columns, named in camel case after their terms, plus one group of {@code <prefix>_<field>}
 * columns per checklist configured in {@link TableBuildConfig#getClassifications()}. The verbatim
 * values are in the verbatim and extension tables only. Each checklist's columns include its {@code
 * higherClassification}, {@code parentNameUsage} and {@code parentNameUsageID}, and dates are ISO
 * 8601 text ({@link #isoDate}). The event table holds the event's effective values: its own, else
 * those inherited from its parents ({@link #effectiveValues}).
 *
 * <p>The descriptor of each verbatim and extension table, {@code _gbif_schema.json}, has a {@code
 * terms} object: column -> term URI. The columns named in {@link
 * ParquetExportConfig#getBloomFilterColumns()} have Parquet bloom filters.
 */
@Slf4j
public final class ParquetExport {

  public static final String VERSION = "1.1.0";

  public static final String GBIF_ID = "gbifID";
  public static final String EVENT_ID = "eventID";

  public static final String OCCURRENCE = "occurrence";
  public static final String EVENT = "event";
  public static final String VERBATIM = "verbatim";
  public static final String MULTIMEDIA = "multimedia";
  public static final String HUMBOLDT = "humboldt";
  public static final String TAXON_COVERAGE = "taxon_coverage";

  /** The export's description, in its root directory. */
  public static final String MANIFEST = "_export.json";

  /** Written last into the root directory, once every table is complete. */
  public static final String SUCCESS = "_SUCCESS";

  /** Ranks of the classification columns, in order. */
  static final List<String> RANKS =
      List.of(
          "kingdom",
          "phylum",
          "class",
          "order",
          "superfamily",
          "family",
          "subfamily",
          "tribe",
          "subtribe",
          "genus",
          "subgenus",
          "species");

  /** Fields of a checklist's classification map, as written by the HDFS record converter. */
  static final List<String> CLASSIFICATION_FIELDS = classificationFields();

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private ParquetExport() {}

  /** The configuration, with defaults when the pipelines configuration has none. */
  public static ParquetExportConfig exportConfig(PipelinesConfig config) {
    return config.getParquetExportConfig() != null
        ? config.getParquetExportConfig()
        : new ParquetExportConfig();
  }

  public static boolean isEnabled(PipelinesConfig config) {
    return exportConfig(config).isEnabled();
  }

  // ---------------------------------------------------------------------------------------------
  // occurrences

  /**
   * Writes the occurrence export of an attempt to {@code <attemptPath>/parquet_export}, replacing
   * any earlier one. The records are cut into gbifID ranges once, and each table is written with
   * one file per range (see {@link CoRangedWriter}).
   */
  public static Map<String, WrittenTable> writeOccurrenceExport(
      SparkSession spark,
      PipelinesConfig config,
      Dataset<Occurrence> occurrences,
      MetadataRecord metadata,
      String attemptPath) {

    long start = System.currentTimeMillis();
    ParquetExportConfig exportConfig = exportConfig(config);
    String root = attemptPath + "/" + Directories.PARQUET_EXPORT;
    deleteIfExists(spark, root);

    Dataset<Row> source = occurrenceSource(occurrences);
    Dataset<Row> keys = source.select(GBIF_ID).where(col(GBIF_ID).isNotNull());
    long keyCount = keys.count();
    Ranges ranges = CoRangedWriter.ranges(keys, GBIF_ID, keyCount, exportConfig);
    Map<String, WrittenTable> written = new LinkedHashMap<>();
    {
      write(
          spark,
          exportConfig,
          root,
          GBIF_ID,
          ranges,
          written,
          OCCURRENCE,
          occurrenceTable(config, occurrences, metadata));
      write(
          spark,
          exportConfig,
          root,
          GBIF_ID,
          ranges,
          written,
          VERBATIM,
          verbatimTable(source, GBIF_ID, ExportTerms.OCCURRENCE),
          termMap(ExportTerms.OCCURRENCE.coreTerms));
      writeIfRows(
          spark,
          exportConfig,
          root,
          GBIF_ID,
          ranges,
          written,
          MULTIMEDIA,
          itemsTable(source, GBIF_ID, "multimedia.multimediaItems"));
      writeExtensions(
          spark, exportConfig, root, GBIF_ID, ranges, written, source, ExportTerms.OCCURRENCE);
    }

    Map<String, Long> countries = Map.of();
    if (exportConfig.getCountrySplitThreshold() > 0
        && keyCount > exportConfig.getCountrySplitThreshold()) {
      countries = CountryCuts.write(spark, exportConfig, root, written.keySet());
    }
    finish(spark, root, OCCURRENCE, GBIF_ID, "bigint", metadata, attemptPath, written, countries);
    log.info(
        "Wrote the occurrence export of {} records in {} tables to {} in {} secs",
        keyCount,
        written.size(),
        root,
        (System.currentTimeMillis() - start) / 1000);
    return written;
  }

  /** The occurrences with their gbifID as a number, for the keys and the verbatim tables. */
  static Dataset<Row> occurrenceSource(Dataset<Occurrence> occurrences) {
    return occurrences
        .toDF()
        .withColumn(
            GBIF_ID, coalesce(col("internalId"), col("identifier.internalId")).cast("bigint"));
  }

  /**
   * The interpreted occurrence table: the HDFS record without its verbatim columns, the record and
   * core ids, and a group of columns per configured classification.
   */
  public static Dataset<Row> occurrenceTable(
      PipelinesConfig config, Dataset<Occurrence> occurrences, MetadataRecord metadata) {

    Dataset<Row> hdfs =
        occurrences
            .map(
                (MapFunction<Occurrence, Tuple2<OccurrenceHdfsRecord, RecordKeys>>)
                    o ->
                        new Tuple2<>(
                            OccurrenceHdfsRecordConverter.builder()
                                .metadataRecord(metadata)
                                .extendedRecord(o.getVerbatim())
                                .basicRecord(o.getBasic())
                                .locationRecord(o.getLocation())
                                .temporalRecord(o.getTemporal())
                                .multiTaxonRecord(o.getTaxon())
                                .grscicollRecord(o.getGrscicoll())
                                .identifierRecord(o.getIdentifier())
                                .multimediaRecord(o.getMultimedia())
                                .dnaDerivedDataRecord(o.getDnaDerivedData())
                                .clusteringRecord(o.getClustering())
                                .build()
                                .convert(),
                            new RecordKeys(o.getId(), o.getCoreId())),
                Encoders.tuple(
                    Encoders.bean(OccurrenceHdfsRecord.class), Encoders.bean(RecordKeys.class)))
            .toDF();
    return occurrenceTableFromHdfs(classifications(config), hdfs);
  }

  /**
   * The occurrence table from a frame of (HDFS record, record keys) pairs, as columns {@code _1}
   * and {@code _2}.
   */
  static Dataset<Row> occurrenceTableFromHdfs(
      Map<String, String> classifications, Dataset<Row> pairs) {

    StructType hdfsSchema = (StructType) pairs.schema().apply("_1").dataType();
    List<Column> columns = new ArrayList<>();
    columns.add(col("_1.gbifid").cast("bigint").as(GBIF_ID));
    columns.add(col("_2.id").as("id"));
    columns.add(col("_2.coreId").as("coreId"));
    for (StructField f : hdfsSchema.fields()) {
      String name = f.name();
      if (name.equalsIgnoreCase("gbifid") || isVerbatimOrMap(name)) {
        continue;
      }
      columns.addAll(
          FlatColumns.flatColumns(
              col("_1." + FlatColumns.quote(name)), f.dataType(), FlatColumns.camelName(name)));
    }
    classifications.forEach(
        (checklistKey, prefix) -> columns.addAll(classificationColumns(checklistKey, prefix)));
    Dataset<Row> table = pairs.select(columns.toArray(new Column[0]));
    table = withHigherClassification(table, "", true);
    for (String prefix : classifications.values()) {
      table = withHigherClassification(table, prefix + "_", false);
    }
    return FlatColumns.checkUnique(isoDates(table));
  }

  /**
   * The classification above the name of one checklist's columns ({@code prefix} "" for the default
   * checklist): {@code higherClassification}, the names of the ranks top down joined by {@code " |
   * "}, {@code parentNameUsage} and {@code parentNameUsageID}, the lowest of them. The usage itself
   * and its accepted usage are left out. For the default checklist the columns are replaced where
   * they can be computed, and kept as they are otherwise.
   */
  static Dataset<Row> withHigherClassification(Dataset<Row> table, String prefix, boolean keep) {
    List<String> names = List.of(table.columns());
    if (!names.contains(prefix + "taxonKey")) {
      return table;
    }
    Column taxonKey = col(prefix + "taxonKey");
    Column acceptedKey = col(prefix + "acceptedTaxonKey");
    List<Column> ranks = new ArrayList<>();
    for (String rank : RANKS) {
      if (names.contains(prefix + rank + "Key") && names.contains(prefix + rank)) {
        ranks.add(
            struct(
                col(FlatColumns.quote(prefix + rank + "Key")).as("k"),
                col(FlatColumns.quote(prefix + rank)).as("n")));
      }
    }
    if (ranks.isEmpty()) {
      return table;
    }
    Column higher =
        filter(
            array(ranks.toArray(new Column[0])),
            x ->
                x.getField("k")
                    .isNotNull()
                    .and(not(x.getField("k").eqNullSafe(taxonKey)))
                    .and(not(x.getField("k").eqNullSafe(acceptedKey))));
    Column any = size(higher).gt(0);
    Column last = element_at(higher, -1);
    Map<String, Column> computed = new LinkedHashMap<>();
    computed.put(
        "higherClassification",
        when(any, concat_ws(" | ", transform(higher, x -> x.getField("n")))));
    computed.put("parentNameUsage", when(any, last.getField("n")));
    computed.put("parentNameUsageID", when(any, last.getField("k")));
    String tmp = "_higher_";
    Dataset<Row> out = table;
    for (Map.Entry<String, Column> e : computed.entrySet()) {
      String name = prefix + e.getKey();
      Column value = e.getValue();
      if (keep && names.contains(name)) {
        value = coalesce(value, col(name));
      }
      out = out.withColumn(names.contains(name) ? name : tmp + name, value);
    }
    for (String c : out.columns()) {
      if (c.startsWith(tmp)) {
        out = out.withColumnRenamed(c, c.substring(tmp.length()));
      }
    }
    return out;
  }

  /** Columns of dates as epoch seconds (or milliseconds) in the HDFS records. */
  static final Set<String> DATE_COLUMNS =
      Set.of(
          "eventDateGte",
          "eventDateLte",
          "dateIdentified",
          "modified",
          "lastCrawled",
          "lastParsed",
          "lastInterpreted",
          "fragmentCreated");

  private static final UserDefinedFunction ISO_DATE =
      udf((UDF1<Long, String>) ParquetExport::isoDate, DataTypes.StringType);

  /** The date columns ({@link #DATE_COLUMNS}) of a table as ISO 8601 text, see {@link #isoDate}. */
  static Dataset<Row> isoDates(Dataset<Row> table) {
    Dataset<Row> out = table;
    for (StructField f : table.schema().fields()) {
      if (DATE_COLUMNS.contains(f.name()) && f.dataType() instanceof LongType) {
        out = out.withColumn(f.name(), ISO_DATE.apply(col(f.name())));
      }
    }
    return out;
  }

  /**
   * An epoch value as ISO 8601 text in UTC: {@code 2024-05-01} at midnight, else {@code
   * 2024-05-01T10:30:00}. Values beyond 10^11 are milliseconds, the others seconds.
   */
  static String isoDate(Long epoch) {
    if (epoch == null) {
      return null;
    }
    Instant instant =
        Math.abs(epoch) > 100_000_000_000L
            ? Instant.ofEpochMilli(epoch)
            : Instant.ofEpochSecond(epoch);
    LocalDateTime t = LocalDateTime.ofInstant(instant, ZoneOffset.UTC).withNano(0);
    return t.toLocalTime().equals(LocalTime.MIDNIGHT)
        ? t.toLocalDate().toString()
        : t.format(DateTimeFormatter.ISO_LOCAL_DATE_TIME);
  }

  /** Verbatim columns, the JSON copies of the extensions and the per-checklist maps. */
  private static boolean isVerbatimOrMap(String hdfsName) {
    String n = hdfsName.toLowerCase(Locale.ROOT);
    return n.startsWith("v_")
        || n.startsWith("ext_")
        || n.equals("classifications")
        || n.equals("classificationdetails")
        || n.equals("taxonomicstatuses")
        || n.equals("taxonomicissues");
  }

  /** The columns of one configured checklist, e.g. gbif_taxonKey, gbif_kingdom. */
  static List<Column> classificationColumns(String checklistKey, String prefix) {
    Column details = element_at(col("_1.classificationdetails"), lit(checklistKey));
    List<Column> columns = new ArrayList<>();
    for (String field : CLASSIFICATION_FIELDS) {
      Column value = element_at(details, lit(field));
      if (field.equals("environments")) {
        value = split(value, ",");
      }
      columns.add(value.as(prefix + "_" + classificationColumnName(field)));
    }
    columns.add(
        element_at(col("_1.taxonomicstatuses"), lit(checklistKey)).as(prefix + "_taxonomicStatus"));
    columns.add(
        element_at(col("_1.taxonomicissues"), lit(checklistKey)).as(prefix + "_taxonomicIssue"));
    columns.add(element_at(col("_1.classifications"), lit(checklistKey)).as(prefix + "_taxonKeys"));
    return columns;
  }

  static String classificationColumnName(String field) {
    if (field.endsWith("key") && RANKS.contains(field.substring(0, field.length() - 3))) {
      return field.substring(0, field.length() - 3) + "Key";
    }
    return FlatColumns.camelName(field);
  }

  private static List<String> classificationFields() {
    List<String> fields = new ArrayList<>();
    fields.addAll(
        List.of(
            "taxonkey",
            "scientificname",
            "acceptedtaxonkey",
            "acceptednameusageid",
            "acceptedscientificname",
            "taxonrank",
            "genericname",
            "infragenericepithet",
            "specificepithet",
            "infraspecificepithet"));
    RANKS.forEach(r -> fields.add(r + "key"));
    fields.addAll(RANKS);
    fields.addAll(List.of("iucnredlistcategory", "environments"));
    return Collections.unmodifiableList(fields);
  }

  /** checklistKey -> column prefix, as configured for the table build. */
  static Map<String, String> classifications(PipelinesConfig config) {
    TableBuildConfig tableBuild = config == null ? null : config.getTableBuildConfig();
    if (tableBuild == null || tableBuild.getClassifications() == null) {
      return Map.of();
    }
    return new java.util.TreeMap<>(tableBuild.getClassifications())
        .entrySet().stream()
            .sorted(Map.Entry.comparingByValue())
            .collect(
                Collectors.toMap(
                    Map.Entry::getKey, Map.Entry::getValue, (a, b) -> a, LinkedHashMap::new));
  }

  // ---------------------------------------------------------------------------------------------
  // events

  /**
   * Writes the event export of an attempt to {@code <attemptPath>/event_parquet_export}, replacing
   * any earlier one. {@code events} should be read from Parquet.
   */
  public static Map<String, WrittenTable> writeEventExport(
      SparkSession spark,
      PipelinesConfig config,
      Dataset<Event> events,
      MetadataRecord metadata,
      String attemptPath) {

    long start = System.currentTimeMillis();
    ParquetExportConfig exportConfig = exportConfig(config);
    String root = attemptPath + "/" + Directories.EVENT_PARQUET_EXPORT;
    deleteIfExists(spark, root);

    Dataset<Row> source = events.toDF().withColumn(EVENT_ID, col("id"));
    Dataset<Row> keys = source.select(EVENT_ID).where(col(EVENT_ID).isNotNull());
    long keyCount = keys.count();
    Ranges ranges = CoRangedWriter.ranges(keys, EVENT_ID, keyCount, exportConfig);
    Map<String, WrittenTable> written = new LinkedHashMap<>();
    {
      write(
          spark,
          exportConfig,
          root,
          EVENT_ID,
          ranges,
          written,
          EVENT,
          eventTable(events, metadata));
      write(
          spark,
          exportConfig,
          root,
          EVENT_ID,
          ranges,
          written,
          VERBATIM,
          verbatimTable(source, EVENT_ID, ExportTerms.EVENT),
          termMap(ExportTerms.EVENT.coreTerms));
      writeIfRows(
          spark,
          exportConfig,
          root,
          EVENT_ID,
          ranges,
          written,
          MULTIMEDIA,
          itemsTable(source, EVENT_ID, "multimedia.multimediaItems"));
      writeIfRows(
          spark,
          exportConfig,
          root,
          EVENT_ID,
          ranges,
          written,
          HUMBOLDT,
          itemsTable(source, EVENT_ID, "humboldt.humboldtItems"));
      writeIfRows(
          spark,
          exportConfig,
          root,
          EVENT_ID,
          ranges,
          written,
          TAXON_COVERAGE,
          taxonCoverageTable(source));
      writeExtensions(
          spark, exportConfig, root, EVENT_ID, ranges, written, source, ExportTerms.EVENT);
    }

    finish(spark, root, EVENT, EVENT_ID, "varchar", metadata, attemptPath, written, Map.of());
    log.info(
        "Wrote the event export of {} events in {} tables to {} in {} secs",
        keyCount,
        written.size(),
        root,
        (System.currentTimeMillis() - start) / 1000);
    return written;
  }

  /**
   * The interpreted event table: the event's HDFS record without its verbatim columns, its lineage,
   * the values inherited from its parents and those derived from its children.
   */
  public static Dataset<Row> eventTable(Dataset<Event> events, MetadataRecord metadata) {
    Dataset<Row> pairs =
        events
            .map(
                (MapFunction<Event, Tuple2<EventHdfsRecord, EventExtras>>)
                    e -> new Tuple2<>(toEventHdfs(e, metadata), extras(e)),
                Encoders.tuple(
                    Encoders.bean(EventHdfsRecord.class), Encoders.bean(EventExtras.class)))
            .toDF();
    return eventTableFromPairs(pairs);
  }

  static Dataset<Row> eventTableFromPairs(Dataset<Row> pairs) {
    StructType hdfsSchema = (StructType) pairs.schema().apply("_1").dataType();
    List<Column> columns = new ArrayList<>();
    columns.add(col("_2.id").as(EVENT_ID));
    for (StructField f : hdfsSchema.fields()) {
      String name = f.name();
      // eventid: the event's verbatim eventID, in the verbatim table as dwc_eventID
      if (name.equalsIgnoreCase("eventid") || isVerbatimOrMap(name)) {
        continue;
      }
      columns.addAll(
          FlatColumns.flatColumns(
              col("_1." + FlatColumns.quote(name)), f.dataType(), FlatColumns.camelName(name)));
    }
    columns.add(col("_2.lineage").as("lineage"));
    columns.add(col("_2.locationInherited.inheritedFrom").as("locationInheritedFrom"));
    columns.add(col("_2.locationInherited.countryCode").as("inheritedCountryCode"));
    columns.add(col("_2.locationInherited.stateProvince").as("inheritedStateProvince"));
    columns.add(col("_2.locationInherited.decimalLatitude").as("inheritedDecimalLatitude"));
    columns.add(col("_2.locationInherited.decimalLongitude").as("inheritedDecimalLongitude"));
    columns.add(col("_2.temporalInherited.inheritedFrom").as("temporalInheritedFrom"));
    columns.add(col("_2.temporalInherited.year").as("inheritedYear"));
    columns.add(col("_2.temporalInherited.month").as("inheritedMonth"));
    columns.add(col("_2.temporalInherited.day").as("inheritedDay"));
    columns.add(col("_2.eventInherited.inheritedFrom").as("eventInheritedFrom"));
    columns.add(col("_2.eventInherited.locationID").as("inheritedLocationID"));
    columns.add(col("_2.eventInherited.eventType").as("inheritedEventType"));
    columns.add(col("_2.wktConvexHull").as("wktConvexHull"));
    columns.add(col("_2.temporalCoverage.gte").as("temporalCoverageGte"));
    columns.add(col("_2.temporalCoverage.lte").as("temporalCoverageLte"));
    return FlatColumns.checkUnique(
        isoDates(effectiveValues(pairs.select(columns.toArray(new Column[0])))));
  }

  /**
   * The event's own values where it has them, else those inherited from its parents: country,
   * state, coordinates (as a pair), date (year, month and day together) and location ID. The
   * inherited columns are then dropped, except {@code inheritedEventType}; the {@code
   * *InheritedFrom} columns say which parent the values came from.
   */
  static Dataset<Row> effectiveValues(Dataset<Row> events) {
    Column ownCoordinates =
        col("decimalLatitude").isNotNull().or(col("decimalLongitude").isNotNull());
    Column ownDate = col("year").isNotNull();
    return events
        .withColumn("countryCode", coalesce(col("countryCode"), col("inheritedCountryCode")))
        .withColumn("stateProvince", coalesce(col("stateProvince"), col("inheritedStateProvince")))
        .withColumn(
            "decimalLatitude",
            when(ownCoordinates, col("decimalLatitude")).otherwise(col("inheritedDecimalLatitude")))
        .withColumn(
            "decimalLongitude",
            when(ownCoordinates, col("decimalLongitude"))
                .otherwise(col("inheritedDecimalLongitude")))
        .withColumn("month", when(ownDate, col("month")).otherwise(col("inheritedMonth")))
        .withColumn("day", when(ownDate, col("day")).otherwise(col("inheritedDay")))
        .withColumn("year", when(ownDate, col("year")).otherwise(col("inheritedYear")))
        .withColumn("locationID", coalesce(col("locationID"), col("inheritedLocationID")))
        .drop(
            "inheritedCountryCode",
            "inheritedStateProvince",
            "inheritedDecimalLatitude",
            "inheritedDecimalLongitude",
            "inheritedYear",
            "inheritedMonth",
            "inheritedDay",
            "inheritedLocationID");
  }

  private static EventHdfsRecord toEventHdfs(Event e, MetadataRecord metadata) {
    return EventHdfsRecordConverter.builder()
        .metadataRecord(metadata)
        .extendedRecord(e.getVerbatim())
        .locationRecord(e.getLocation())
        .temporalRecord(e.getTemporal())
        .identifierRecord(e.getIdentifier())
        .multimediaRecord(e.getMultimedia())
        .eventCoreRecord(e.getEventCore())
        .humboldtRecord(e.getHumboldt())
        .build()
        .convert();
  }

  private static EventExtras extras(Event e) {
    DerivedMetadataRecord derived = e.getDerivedMetadata();
    return EventExtras.builder()
        .id(e.getId())
        .lineage(e.getLineage())
        .locationInherited(e.getLocationInherited())
        .temporalInherited(e.getTemporalInherited())
        .eventInherited(e.getEventInherited())
        .wktConvexHull(derived == null ? null : derived.getWktConvexHull())
        .temporalCoverage(derived == null ? null : derived.getTemporalCoverage())
        .build();
  }

  /**
   * The taxa found under each event, one row per taxon and checklist: {@code
   * derivedMetadata.taxonomicCoverage.classifications}, keyed by checklist.
   */
  static Dataset<Row> taxonCoverageTable(Dataset<Row> source) {
    if (!hasField(source.schema(), "derivedMetadata", "taxonomicCoverage", "classifications")) {
      return null;
    }
    Dataset<Row> byChecklist =
        source.select(
            col(EVENT_ID),
            explode(col("derivedMetadata.taxonomicCoverage.classifications"))
                .as(new String[] {"checklistKey", "taxa"}));
    Dataset<Row> rows =
        byChecklist.select(
            col(EVENT_ID),
            col("checklistKey"),
            posexplode(col("taxa")).as(new String[] {ExportTerms.ROW_NUMBER, "taxon"}));
    StructType taxon = (StructType) rows.schema().apply("taxon").dataType();
    List<Column> columns = new ArrayList<>();
    columns.add(col(EVENT_ID));
    columns.add(col("checklistKey"));
    columns.add(col(ExportTerms.ROW_NUMBER));
    for (StructField f : taxon.fields()) {
      columns.addAll(FlatColumns.flatColumns(col("taxon." + f.name()), f.dataType(), f.name()));
    }
    return FlatColumns.checkUnique(rows.select(columns.toArray(new Column[0])));
  }

  // ---------------------------------------------------------------------------------------------
  // tables common to occurrences and events

  /**
   * The verbatim core record, one column per known term (see {@link ExportTerms}) and the unknown
   * terms as a JSON object in {@code otherTerms}.
   */
  public static Dataset<Row> verbatimTable(
      Dataset<Row> source, String keyColumn, ExportTerms terms) {
    Column coreTerms = col("verbatim.coreTerms");
    List<Column> columns = new ArrayList<>();
    columns.add(col(keyColumn));
    columns.add(col("verbatim.id").as("id"));
    columns.add(col("verbatim.coreId").as("coreId"));
    for (TermColumn t : terms.coreTerms) {
      columns.add(element_at(coreTerms, lit(t.qualifiedName)).as(t.name));
    }
    columns.add(otherTerms(coreTerms, terms.coreTerms).as(ExportTerms.OTHER_TERMS));
    return source.select(columns.toArray(new Column[0]));
  }

  /** The unknown terms of a term map as a JSON object, null when there are none. */
  static Column otherTerms(Column termMap, List<TermColumn> known) {
    Object[] knownNames = known.stream().map(t -> t.qualifiedName).toArray(Object[]::new);
    Column other = map_filter(termMap, (k, v) -> not(k.isin(knownNames)));
    return when(size(other).gt(0), to_json(other));
  }

  /**
   * One row per item of an array of structs, e.g. {@code multimedia.multimediaItems}: the key, the
   * item's position as {@code rowNumber} and the item's fields, flattened. Null if the source has
   * no such array.
   */
  static Dataset<Row> itemsTable(Dataset<Row> source, String keyColumn, String arrayPath) {
    String[] path = arrayPath.split("\\.");
    if (!hasField(source.schema(), path)) {
      return null;
    }
    Dataset<Row> rows =
        source.select(
            col(keyColumn),
            posexplode(col(arrayPath)).as(new String[] {ExportTerms.ROW_NUMBER, "item"}));
    StructType item = (StructType) rows.schema().apply("item").dataType();
    List<Column> columns = new ArrayList<>();
    columns.add(col(keyColumn));
    columns.add(col(ExportTerms.ROW_NUMBER));
    for (StructField f : item.fields()) {
      columns.addAll(
          FlatColumns.flatColumns(
              col("item." + FlatColumns.quote(f.name())), f.dataType(), f.name()));
    }
    return FlatColumns.checkUnique(rows.select(columns.toArray(new Column[0])));
  }

  /**
   * Writes one table per known extension the records have. The extension rows are exploded once and
   * kept on disk while the tables are written; extensions that are not known are logged and not
   * exported.
   */
  private static void writeExtensions(
      SparkSession spark,
      ParquetExportConfig config,
      String root,
      String keyColumn,
      Ranges ranges,
      Map<String, WrittenTable> written,
      Dataset<Row> source,
      ExportTerms terms) {

    Dataset<Row> extensionRows = extensionRows(source, keyColumn).persist(StorageLevel.DISK_ONLY());
    try {
      List<String> rowTypes =
          new ArrayList<>(
              extensionRows.select("rowType").distinct().as(Encoders.STRING()).collectAsList());
      // known extensions in directory order, then the unknown ones
      rowTypes.sort(
          java.util.Comparator.comparing(
              (String rt) -> {
                ExtensionTableDef def = terms.extensionFor(rt);
                return def == null ? "~" + rt : def.directory;
              }));
      for (String rowType : rowTypes) {
        ExtensionTableDef def = terms.extensionFor(rowType);
        if (def == null) {
          log.warn("Extension {} is not known, it is not exported", rowType);
          continue;
        }
        write(
            spark,
            config,
            root,
            keyColumn,
            ranges,
            written,
            def.directory,
            extensionTable(extensionRows.where(col("rowType").equalTo(rowType)), keyColumn, def),
            termMap(def.terms));
      }
    } finally {
      extensionRows.unpersist();
    }
  }

  /** Every verbatim extension row: the key, the row type, the row's position and its terms. */
  static Dataset<Row> extensionRows(Dataset<Row> source, String keyColumn) {
    return source
        .select(
            col(keyColumn),
            explode(col("verbatim.extensions")).as(new String[] {"rowType", "rows"}))
        .select(
            col(keyColumn),
            col("rowType"),
            posexplode(col("rows")).as(new String[] {ExportTerms.ROW_NUMBER, "terms"}));
  }

  /** The rows of one extension: the key, the row's position and one column per known term. */
  public static Dataset<Row> extensionTable(
      Dataset<Row> extensionRows, String keyColumn, ExtensionTableDef def) {
    List<Column> columns = new ArrayList<>();
    columns.add(col(keyColumn));
    columns.add(col(ExportTerms.ROW_NUMBER));
    for (TermColumn t : def.terms) {
      columns.add(element_at(col("terms"), lit(t.qualifiedName)).as(t.name));
    }
    columns.add(otherTerms(col("terms"), def.terms).as(ExportTerms.OTHER_TERMS));
    return extensionRows.select(columns.toArray(new Column[0]));
  }

  // ---------------------------------------------------------------------------------------------
  // writing

  private static void write(
      SparkSession spark,
      ParquetExportConfig config,
      String root,
      String keyColumn,
      Ranges ranges,
      Map<String, WrittenTable> written,
      String directory,
      Dataset<Row> rows) {
    if (rows == null) {
      return;
    }
    write(spark, config, root, keyColumn, ranges, written, directory, rows, null);
  }

  /** Writes a table whose columns stand for terms: {@code terms} is column -> term URI. */
  private static void write(
      SparkSession spark,
      ParquetExportConfig config,
      String root,
      String keyColumn,
      Ranges ranges,
      Map<String, WrittenTable> written,
      String directory,
      Dataset<Row> rows,
      Map<String, String> terms) {
    if (rows == null) {
      return;
    }
    WrittenTable table =
        CoRangedWriter.write(spark, config, root, directory, keyColumn, ranges, rows);
    writeDescriptor(spark, root + "/" + directory, directory, keyColumn, rows.schema(), terms);
    written.put(directory, table);
  }

  /** Column -> term URI of the columns of a verbatim or extension table. */
  static Map<String, String> termMap(List<TermColumn> terms) {
    Map<String, String> map = new LinkedHashMap<>();
    terms.forEach(t -> map.put(t.name, t.qualifiedName));
    return map;
  }

  /** Writes an item table, and removes it again when it has no rows. */
  private static void writeIfRows(
      SparkSession spark,
      ParquetExportConfig config,
      String root,
      String keyColumn,
      Ranges ranges,
      Map<String, WrittenTable> written,
      String directory,
      Dataset<Row> rows) {
    write(spark, config, root, keyColumn, ranges, written, directory, rows);
    WrittenTable table = written.get(directory);
    if (table != null && table.getRows() == 0) {
      written.remove(directory);
      deleteIfExists(spark, root + "/" + directory);
    }
  }

  /** The table's descriptor, {@code _gbif_schema.json}, as for the other GBIF Parquet outputs. */
  private static void writeDescriptor(
      SparkSession spark,
      String directory,
      String table,
      String keyColumn,
      StructType schema,
      Map<String, String> terms) {
    try {
      ObjectNode node = MAPPER.createObjectNode();
      node.put("name", table);
      node.put("version", VERSION);
      node.put("key", keyColumn);
      node.put("parquetSchema", ParquetSchemas.toParquetMessage(table, schema));
      if (terms != null) {
        ObjectNode termNode = node.putObject("terms");
        terms.forEach(termNode::put);
      }
      writeText(
          spark,
          new Path(directory, ParquetSchemas.DESCRIPTOR_FILE),
          MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(node));
    } catch (IOException e) {
      log.warn("Could not write the schema descriptor of {}", directory, e);
    }
  }

  /** Writes the manifest, then {@code _SUCCESS}. */
  private static void finish(
      SparkSession spark,
      String root,
      String exportName,
      String keyColumn,
      String keyType,
      MetadataRecord metadata,
      String attemptPath,
      Map<String, WrittenTable> written,
      Map<String, Long> countries) {
    try {
      writeText(
          spark,
          new Path(root, MANIFEST),
          manifest(exportName, keyColumn, keyType, metadata, attemptPath, written, countries));
      writeText(spark, new Path(root, SUCCESS), "");
    } catch (IOException e) {
      throw new IllegalStateException("Could not finish the export " + root, e);
    }
  }

  static String manifest(
      String exportName,
      String keyColumn,
      String keyType,
      MetadataRecord metadata,
      String attemptPath,
      Map<String, WrittenTable> written,
      Map<String, Long> countries)
      throws IOException {
    ObjectNode node = MAPPER.createObjectNode();
    node.put("name", exportName);
    node.put("version", VERSION);
    node.put("datasetKey", metadata == null ? null : metadata.getDatasetKey());
    node.put("attempt", new Path(attemptPath).getName());
    node.put("created", Instant.now().toString());
    node.put("key", keyColumn);
    node.put("keyType", keyType);
    node.put("sortedBy", keyColumn);

    // the ranges: the lowest and highest key of each file of the main table, which every other
    // table's file of the same number lies within
    ArrayNode rangeNodes = node.putArray("ranges");
    WrittenTable main = written.get(exportName);
    if (main != null) {
      main.getFiles()
          .forEach(
              (range, file) -> {
                ObjectNode r = rangeNodes.addObject();
                r.put("range", range);
                putKey(r, "min", file.getMinKey());
                putKey(r, "max", file.getMaxKey());
              });
    }

    ObjectNode tables = node.putObject("tables");
    for (WrittenTable t : written.values()) {
      ObjectNode tn = tables.putObject(t.getDirectory());
      tn.put("rows", t.getRows());
      ArrayNode files = tn.putArray("files");
      t.getFiles()
          .forEach(
              (range, file) -> {
                ObjectNode f = files.addObject();
                f.put("range", range);
                f.put("file", file.getFile());
                f.put("rows", file.getRows());
              });
    }
    // the cuts by country, when the export has them: country code -> records
    if (!countries.isEmpty()) {
      ObjectNode countryNode = node.putObject("countries");
      countries.forEach(countryNode::put);
    }
    return MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(node);
  }

  private static void putKey(ObjectNode node, String field, Object key) {
    if (key == null) {
      node.putNull(field);
    } else if (key instanceof Number) {
      node.put(field, ((Number) key).longValue());
    } else {
      node.put(field, key.toString());
    }
  }

  private static void writeText(SparkSession spark, Path path, String text) throws IOException {
    FileSystem fs = path.getFileSystem(spark.sparkContext().hadoopConfiguration());
    try (OutputStream out = fs.create(path, true)) {
      out.write(text.getBytes(StandardCharsets.UTF_8));
    }
  }

  static void deleteIfExists(SparkSession spark, String dir) {
    try {
      Path path = new Path(dir);
      FileSystem fs = path.getFileSystem(spark.sparkContext().hadoopConfiguration());
      if (fs.exists(path) && !fs.delete(path, true)) {
        throw new IOException("Could not delete " + dir);
      }
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }

  /** True if the nested field exists, e.g. multimedia.multimediaItems. */
  static boolean hasField(StructType schema, String... path) {
    StructType current = schema;
    for (int i = 0; i < path.length; i++) {
      if (current.getFieldIndex(path[i]).isEmpty()) {
        return false;
      }
      if (i < path.length - 1) {
        if (!(current.apply(path[i]).dataType() instanceof StructType)) {
          return false;
        }
        current = (StructType) current.apply(path[i]).dataType();
      }
    }
    return true;
  }

  /** The known extension directories, for the generated schemas. */
  static Set<String> extensionDirectories(ExportTerms terms) {
    return terms.extensions.stream().map(e -> e.directory).collect(Collectors.toSet());
  }
}
