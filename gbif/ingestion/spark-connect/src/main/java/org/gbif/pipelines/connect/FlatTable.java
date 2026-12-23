package org.gbif.pipelines.connect;

import static org.apache.spark.sql.functions.array;
import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.element_at;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.split;
import static org.apache.spark.sql.functions.struct;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.spark.api.java.function.MapFunction;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.gbif.pipelines.core.converters.OccurrenceHdfsRecordConverter;
import org.gbif.pipelines.io.avro.BasicRecord;
import org.gbif.pipelines.io.avro.DnaDerivedDataRecord;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.LocationRecord;
import org.gbif.pipelines.io.avro.MetadataRecord;
import org.gbif.pipelines.io.avro.MultiTaxonRecord;
import org.gbif.pipelines.io.avro.MultimediaRecord;
import org.gbif.pipelines.io.avro.OccurrenceHdfsRecord;
import org.gbif.pipelines.io.avro.TemporalRecord;
import org.gbif.pipelines.io.avro.grscicoll.GrscicollRecord;

/** Converts the interpreted records of an occurrence, as JSON, to a row of the occurrence table. */
record FlatTable(MetadataRecord metadata) implements MapFunction<Row, OccurrenceHdfsRecord> {

  private static final List<String> CLASSIFICATION =
      List.of(
          "taxonkey",
          "scientificname",
          "acceptedtaxonkey",
          "acceptednameusageid",
          "acceptedscientificname",
          "genericname",
          "specificepithet",
          "infraspecificepithet",
          "infragenericepithet",
          "taxonrank",
          "kingdomkey",
          "phylumkey",
          "classkey",
          "orderkey",
          "superfamilykey",
          "familykey",
          "subfamilykey",
          "tribekey",
          "subtribekey",
          "genuskey",
          "subgenuskey",
          "specieskey",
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
          "species",
          "iucnredlistcategory");

  @Override
  public OccurrenceHdfsRecord call(Row row) throws Exception {
    return OccurrenceHdfsRecordConverter.builder()
        .metadataRecord(metadata)
        .extendedRecord(read(row, "verbatim", ExtendedRecord.class))
        .basicRecord(read(row, "basic", BasicRecord.class))
        .temporalRecord(read(row, "temporal", TemporalRecord.class))
        .multimediaRecord(read(row, "multimedia", MultimediaRecord.class))
        .dnaDerivedDataRecord(read(row, "dnaDerivedData", DnaDerivedDataRecord.class))
        .locationRecord(read(row, "location", LocationRecord.class))
        .multiTaxonRecord(read(row, "taxon", MultiTaxonRecord.class))
        .grscicollRecord(read(row, "grscicoll", GrscicollRecord.class))
        .build()
        .convert();
  }

  private static <T> T read(Row row, String column, Class<T> type) throws Exception {
    String json = row.getAs(column);
    return json == null ? null : Terms.MAPPER.readValue(json, type);
  }

  /** Adds a column for each checklist key and name, such as gbif_classification. As spark-jobs. */
  static Dataset<Row> withClassifications(Dataset<Row> rows, Map<String, String> names) {
    for (Map.Entry<String, String> name : names.entrySet()) {
      Column key = lit(name.getKey());
      Column details = element_at(col("classificationdetails"), key);
      List<Column> fields = new ArrayList<>();
      CLASSIFICATION.forEach(f -> fields.add(element_at(details, lit(f)).as(f)));
      fields.add(split(element_at(details, lit("environments")), ",").as("environments"));
      fields.add(element_at(col("classifications"), key).as("taxonkeys"));
      fields.add(
          coalesce(element_at(col("taxonomicissues"), key), array().cast("array<string>"))
              .as("taxonomicissue"));
      fields.add(element_at(col("taxonomicstatuses"), key).as("taxonomicstatus"));
      rows =
          rows.withColumn(
              name.getValue() + "_classification", struct(fields.toArray(Column[]::new)));
    }
    return rows;
  }
}
