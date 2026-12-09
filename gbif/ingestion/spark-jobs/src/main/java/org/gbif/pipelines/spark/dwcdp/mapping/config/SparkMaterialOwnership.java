package org.gbif.pipelines.spark.dwcdp.mapping.config;

import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.countDistinct;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.max;
import static org.apache.spark.sql.functions.min;
import static org.apache.spark.sql.functions.trim;
import static org.apache.spark.sql.functions.when;
import static org.gbif.pipelines.spark.dwcdp.mapping.config.MaterialOwnership.EVENT_KEY;
import static org.gbif.pipelines.spark.dwcdp.mapping.config.MaterialOwnership.MATERIAL_KEY;
import static org.gbif.pipelines.spark.dwcdp.mapping.config.MaterialOwnership.OCCURRENCE_ID;
import static org.gbif.pipelines.spark.dwcdp.mapping.config.MaterialOwnership.OCCURRENCE_KEY;

import java.util.Arrays;
import java.util.Optional;
import java.util.stream.Stream;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.gbif.pipelines.spark.dwcdp.mapping.schema.SchemaGraph;
import org.gbif.pipelines.spark.util.TableLoader;

/** Resolve material owners before expanding media or geological facts. */
final class SparkMaterialOwnership {
  private static final String PARENT = "parent_material_pk";
  private static final String DESCENDANT = "descendant_material_pk";
  private static final String FRONTIER = "frontier";
  private static final String IDENTIFIED_EVENT = "identified_event_fk";

  private SparkMaterialOwnership() {}

  static Optional<Dataset<Row>> resolve(TableLoader loader, SchemaGraph graph, boolean eventCore) {
    Optional<Dataset<Row>> materialTable = loader.load("material");
    Optional<Dataset<Row>> candidates = materialCandidates(loader);
    if (materialTable.isEmpty()
        || candidates.isEmpty()
        || !hasColumns(materialTable.get(), "materialEntity_pk")) {
      return Optional.empty();
    }
    Dataset<Row> material = materialTable.get();
    Dataset<Row> selectedMaterials =
        material
            .withColumn(MATERIAL_KEY, value(material, "materialEntity_pk"))
            .join(candidates.get(), new String[] {MATERIAL_KEY}, "left_semi");

    Optional<Dataset<Row>> occurrences =
        loader.load("occurrence").filter(rows -> hasColumns(rows, "occurrence_pk"));
    if (occurrences.isPresent()) {
      // The explicit evidence fragments already cover occurrences with one evidence material.
      selectedMaterials =
          withoutExplicitOwners(selectedMaterials, material, occurrences.get(), graph, eventCore);
    }

    Optional<Dataset<Row>> identifications =
        loader
            .load("identification")
            .filter(rows -> hasColumns(rows, MATERIAL_KEY, OCCURRENCE_KEY));
    if (occurrences.isPresent() && identifications.isPresent()) {
      selectedMaterials =
          withIdentifiedOwners(
              selectedMaterials, material, identifications.get(), occurrences.get());
    } else {
      selectedMaterials =
          selectedMaterials
              .withColumn(OCCURRENCE_KEY, lit(null).cast("string"))
              .withColumn(OCCURRENCE_ID, lit(null).cast("string"))
              .withColumn(IDENTIFIED_EVENT, lit(null).cast("string"));
    }

    if (!eventCore) {
      return Optional.of(
          selectedMaterials
              .filter(col(OCCURRENCE_KEY).isNotNull())
              .select(
                  col(MATERIAL_KEY),
                  col(IDENTIFIED_EVENT).as(EVENT_KEY),
                  col(OCCURRENCE_KEY),
                  col(OCCURRENCE_ID)));
    }

    Optional<Dataset<Row>> events = loader.load("event");
    if (events.isPresent()
        && hasColumns(events.get(), "event_pk", "eventID")
        && hasColumns(selectedMaterials, "derivationEventID")) {
      selectedMaterials =
          selectedMaterials
              .withColumn("derivationEventID", value(selectedMaterials, "derivationEventID"))
              .join(
                  uniqueIdentifiers(
                      events.get(),
                      "eventID",
                      "event_pk",
                      "derivationEventID",
                      "weak_derivation_event"),
                  new String[] {"derivationEventID"},
                  "left");
    }
    Column declaredEvent =
        coalesce(
            value(selectedMaterials, "collectionEvent_fk"),
            value(selectedMaterials, "derivationEvent_fk"),
            value(selectedMaterials, "weak_derivation_event"));
    Column identifiedEvent = col(IDENTIFIED_EVENT);
    Column useOccurrence = col(OCCURRENCE_KEY).isNotNull().and(identifiedEvent.isNotNull());
    Dataset<Row> owners =
        selectedMaterials
            .select(
                col(MATERIAL_KEY),
                when(useOccurrence, identifiedEvent)
                    .otherwise(coalesce(declaredEvent, identifiedEvent))
                    .as(EVENT_KEY),
                when(useOccurrence, col(OCCURRENCE_KEY)).as(OCCURRENCE_KEY),
                when(useOccurrence, col(OCCURRENCE_ID)).as(OCCURRENCE_ID))
            .filter(col(EVENT_KEY).isNotNull());
    return Optional.of(owners);
  }

  private static Optional<Dataset<Row>> materialCandidates(TableLoader loader) {
    Optional<Dataset<Row>> direct =
        loader
            .load("material-media")
            .filter(rows -> hasColumns(rows, MATERIAL_KEY, "media_fk"))
            .map(rows -> rows.select(value(rows, MATERIAL_KEY).as(MATERIAL_KEY)));
    Optional<Dataset<Row>> contextMedia =
        loader
            .load("geological-context-media")
            .filter(rows -> hasColumns(rows, "geologicalContext_fk", "media_fk"));
    Optional<Dataset<Row>> contextual =
        loader
            .load("material-geological-context")
            .filter(rows -> hasColumns(rows, MATERIAL_KEY, "geologicalContext_fk"))
            .flatMap(
                contexts ->
                    contextMedia.map(
                        links ->
                            contexts
                                .select(
                                    value(contexts, MATERIAL_KEY).as(MATERIAL_KEY),
                                    value(contexts, "geologicalContext_fk")
                                        .as("geologicalContext_fk"))
                                .join(
                                    links.select(
                                        value(links, "geologicalContext_fk")
                                            .as("geologicalContext_fk")),
                                    new String[] {"geologicalContext_fk"},
                                    "left_semi")
                                .select(MATERIAL_KEY)));
    Optional<Dataset<Row>> geology =
        loader
            .load("geological-material")
            .filter(rows -> hasColumns(rows, MATERIAL_KEY))
            .map(rows -> rows.select(value(rows, MATERIAL_KEY).as(MATERIAL_KEY)));
    return Stream.of(direct, contextual, geology)
        .flatMap(Optional::stream)
        .reduce(Dataset::unionByName);
  }

  private static Dataset<Row> withoutExplicitOwners(
      Dataset<Row> selectedMaterials,
      Dataset<Row> material,
      Dataset<Row> occurrences,
      SchemaGraph graph,
      boolean eventCore) {
    String materialLink = OccurrenceEnrichment.evidenceMaterialColumn(graph);
    String occurrenceLink = graph.resolve("material", "occurrence", materialLink).targetColumn();
    if (!hasColumns(material, materialLink) || !hasColumns(occurrences, occurrenceLink)) {
      return selectedMaterials;
    }

    Dataset<Row> evidence =
        material.select(
            value(material, "materialEntity_pk").as(MATERIAL_KEY),
            value(material, materialLink).as("evidence_key"));
    Dataset<Row> targets =
        occurrences.select(
            value(occurrences, occurrenceLink).as("evidence_key"),
            value(occurrences, "occurrence_pk").as(OCCURRENCE_KEY),
            value(occurrences, EVENT_KEY).as(EVENT_KEY));
    if (eventCore) {
      targets = targets.filter(col(EVENT_KEY).isNotNull());
    }
    Dataset<Row> explicitOwners =
        evidence
            .join(targets, new String[] {"evidence_key"})
            .groupBy(OCCURRENCE_KEY)
            .agg(
                countDistinct(MATERIAL_KEY).as("material_count"),
                min(MATERIAL_KEY).as(MATERIAL_KEY))
            .filter(col("material_count").equalTo(1))
            .select(MATERIAL_KEY);
    return selectedMaterials.join(explicitOwners, new String[] {MATERIAL_KEY}, "left_anti");
  }

  private static Dataset<Row> withIdentifiedOwners(
      Dataset<Row> selectedMaterials,
      Dataset<Row> material,
      Dataset<Row> identifications,
      Dataset<Row> occurrences) {
    Dataset<Row> descendants =
        descendants(selectedMaterials.select(MATERIAL_KEY).distinct(), material);
    Dataset<Row> identified =
        identifications.select(
            value(identifications, MATERIAL_KEY).as(DESCENDANT),
            value(identifications, OCCURRENCE_KEY).as(OCCURRENCE_KEY));
    Dataset<Row> targets =
        occurrences.select(
            value(occurrences, "occurrence_pk").as(OCCURRENCE_KEY),
            value(occurrences, OCCURRENCE_ID).as(OCCURRENCE_ID),
            value(occurrences, EVENT_KEY).as(EVENT_KEY));
    Dataset<Row> owners =
        descendants
            .join(identified, new String[] {DESCENDANT})
            .join(targets, new String[] {OCCURRENCE_KEY})
            .groupBy(MATERIAL_KEY)
            .agg(
                countDistinct(OCCURRENCE_KEY).as("occurrence_count"),
                min(OCCURRENCE_KEY).as(OCCURRENCE_KEY),
                min(OCCURRENCE_ID).as(OCCURRENCE_ID),
                // A missing event also prevents inferring a shared event for the group.
                min(coalesce(col(EVENT_KEY), lit(""))).as("first_event"),
                max(coalesce(col(EVENT_KEY), lit(""))).as("last_event"))
            .select(
                col(MATERIAL_KEY),
                when(col("occurrence_count").equalTo(1), col(OCCURRENCE_KEY)).as(OCCURRENCE_KEY),
                when(col("occurrence_count").equalTo(1), col(OCCURRENCE_ID)).as(OCCURRENCE_ID),
                when(
                        col("first_event")
                            .equalTo(col("last_event"))
                            .and(col("first_event").notEqual("")),
                        col("first_event"))
                    .as(IDENTIFIED_EVENT));
    return selectedMaterials.join(owners, new String[] {MATERIAL_KEY}, "left");
  }

  private static Dataset<Row> descendants(Dataset<Row> roots, Dataset<Row> material) {
    Dataset<Row> reached = roots.withColumn(DESCENDANT, col(MATERIAL_KEY));
    if (!hasColumns(material, "derivedFromMaterialEntity_fk")
        && !hasColumns(material, "derivedFromMaterialEntityID")) {
      return reached;
    }
    Dataset<Row> edges = parentEdges(material);
    String[] pair = {MATERIAL_KEY, DESCENDANT};
    reached = reached.withColumn(FRONTIER, lit(true));
    while (true) {
      Dataset<Row> expanded =
          reached
              .filter(col(FRONTIER))
              .select(col(MATERIAL_KEY), col(DESCENDANT).as(PARENT))
              .join(edges, new String[] {PARENT})
              .select(col(MATERIAL_KEY), col(DESCENDANT))
              .distinct()
              .join(reached.select(col(MATERIAL_KEY), col(DESCENDANT)), pair, "left_anti")
              .checkpoint(true);
      if (expanded.isEmpty()) {
        return reached.select(col(MATERIAL_KEY), col(DESCENDANT));
      }
      reached =
          reached
              .withColumn(FRONTIER, lit(false))
              .unionByName(expanded.withColumn(FRONTIER, lit(true)))
              .checkpoint(true);
    }
  }

  private static Dataset<Row> parentEdges(Dataset<Row> material) {
    Dataset<Row> children =
        material.select(
            value(material, "materialEntity_pk").as(DESCENDANT),
            value(material, "derivedFromMaterialEntity_fk").as("parent_fk"),
            value(material, "derivedFromMaterialEntityID").as("parent_id"));
    if (hasColumns(material, "derivedFromMaterialEntityID")) {
      // Older packages sometimes use package PKs in this field and omit materialEntityID.
      String id =
          hasColumns(material, "materialEntityID") ? "materialEntityID" : "materialEntity_pk";
      children =
          children.join(
              uniqueIdentifiers(material, id, "materialEntity_pk", "parent_id", "weak_parent"),
              new String[] {"parent_id"},
              "left");
    }
    return children
        .select(
            coalesce(col("parent_fk"), value(children, "weak_parent")).as(PARENT), col(DESCENDANT))
        .filter(col(PARENT).isNotNull().and(col(DESCENDANT).isNotNull()));
  }

  private static Dataset<Row> uniqueIdentifiers(
      Dataset<Row> rows, String id, String key, String lookup, String result) {
    return rows.select(value(rows, id).as("lookup_id"), value(rows, key).as("lookup_key"))
        .filter(col("lookup_id").isNotNull().and(col("lookup_key").isNotNull()))
        .groupBy("lookup_id")
        .agg(countDistinct("lookup_key").as("key_count"), min("lookup_key").as(result))
        .filter(col("key_count").equalTo(1))
        .select(col("lookup_id").as(lookup), col(result));
  }

  private static boolean hasColumns(Dataset<Row> rows, String... columns) {
    return Arrays.asList(rows.columns()).containsAll(Arrays.asList(columns));
  }

  private static Column value(Dataset<Row> rows, String column) {
    if (!hasColumns(rows, column)) {
      return lit(null).cast("string");
    }
    Column value = rows.col(column).cast("string");
    return when(trim(value).notEqual(""), value);
  }
}
