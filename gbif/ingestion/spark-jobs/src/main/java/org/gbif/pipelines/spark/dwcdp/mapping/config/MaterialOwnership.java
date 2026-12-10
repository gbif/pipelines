package org.gbif.pipelines.spark.dwcdp.mapping.config;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.ComputedResource;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.RelationCardinality;
import org.gbif.pipelines.spark.dwcdp.mapping.schema.SchemaField;
import org.gbif.pipelines.spark.dwcdp.mapping.schema.SchemaGraph;
import org.gbif.pipelines.spark.dwcdp.mapping.schema.SchemaRelation;
import org.gbif.pipelines.spark.dwcdp.mapping.schema.SchemaResource;

/** Schema of the computed owner of material-derived extension rows. */
final class MaterialOwnership {
  static final String RESOURCE = "__material-owner";
  static final String MATERIAL_KEY = "materialEntity_fk";
  static final String EVENT_KEY = "event_fk";
  static final String OCCURRENCE_KEY = "occurrence_fk";
  static final String OCCURRENCE_ID = "occurrenceID";

  private static final Set<String> COLUMNS =
      Set.of(MATERIAL_KEY, EVENT_KEY, OCCURRENCE_KEY, OCCURRENCE_ID);

  private static final Map<String, List<String>> INPUTS =
      Map.of(
          "material",
          List.of(
              "materialEntity_pk",
              "materialEntityID",
              "derivedFromMaterialEntity_fk",
              "derivedFromMaterialEntityID",
              "evidenceForOccurrence_fk",
              "evidenceForOccurrenceID",
              "collectionEvent_fk",
              "derivationEvent_fk",
              "derivationEventID"),
          "material-media",
          List.of(MATERIAL_KEY, "media_fk"),
          "material-geological-context",
          List.of(MATERIAL_KEY, "geologicalContext_fk"),
          "geological-context-media",
          List.of("geologicalContext_fk", "media_fk"),
          "geological-material",
          List.of(MATERIAL_KEY),
          "identification",
          List.of(MATERIAL_KEY, OCCURRENCE_KEY),
          "occurrence",
          List.of("occurrence_pk", OCCURRENCE_ID, EVENT_KEY),
          "event",
          List.of("event_pk", "eventID"));

  private static final SchemaResource OWNER =
      new SchemaResource(
          RESOURCE,
          Map.of(
              MATERIAL_KEY, new SchemaField(MATERIAL_KEY, true, true),
              EVENT_KEY, new SchemaField(EVENT_KEY, false, false),
              OCCURRENCE_KEY, new SchemaField(OCCURRENCE_KEY, false, false),
              OCCURRENCE_ID, new SchemaField(OCCURRENCE_ID, false, false)),
          Optional.of(MATERIAL_KEY),
          Optional.empty());

  private MaterialOwnership() {}

  static ComputedResource resource(SchemaGraph graph, boolean eventCore) {
    return new ComputedResource(
        RESOURCE,
        COLUMNS,
        INPUTS,
        MaterialOwnership::withOwnership,
        loader -> SparkMaterialOwnership.resolve(loader, graph, eventCore));
  }

  /** Add the internal resource to the mapping graph. */
  static SchemaGraph withOwnership(SchemaGraph graph) {
    List<SchemaRelation> ownerRelations =
        Stream.of(
                relation(graph, MATERIAL_KEY, "material", "materialEntity_pk"),
                relation(graph, EVENT_KEY, "event", "event_pk"),
                relation(graph, OCCURRENCE_KEY, "occurrence", "occurrence_pk"))
            .flatMap(Optional::stream)
            .toList();
    return new SchemaGraph() {
      @Override
      public boolean hasResource(String resource) {
        return RESOURCE.equals(resource) || graph.hasResource(resource);
      }

      @Override
      public boolean hasColumn(String resource, String column) {
        return RESOURCE.equals(resource)
            ? COLUMNS.contains(column)
            : graph.hasColumn(resource, column);
      }

      @Override
      public Optional<SchemaResource> resource(String resource) {
        return RESOURCE.equals(resource) ? Optional.of(OWNER) : graph.resource(resource);
      }

      @Override
      public List<SchemaRelation> relations(String source, String target) {
        if (RESOURCE.equals(source) || RESOURCE.equals(target)) {
          return relationsFrom(source).stream()
              .filter(relation -> target.equals(relation.targetResource()))
              .toList();
        }
        return graph.relations(source, target);
      }

      @Override
      public List<SchemaRelation> relationsFrom(String source) {
        if (RESOURCE.equals(source)) {
          return ownerRelations;
        }
        return Stream.concat(
                graph.relationsFrom(source).stream(),
                ownerRelations.stream()
                    .filter(relation -> source.equals(relation.targetResource()))
                    .map(
                        relation ->
                            SchemaRelation.relation(
                                source,
                                relation.targetColumn(),
                                RESOURCE,
                                relation.sourceColumn(),
                                null,
                                RelationCardinality.ONE_TO_MANY)))
            .toList();
      }
    };
  }

  private static Optional<SchemaRelation> relation(
      SchemaGraph graph, String column, String target, String targetKey) {
    return graph.hasColumn(target, targetKey)
        ? Optional.of(
            SchemaRelation.relation(
                RESOURCE, column, target, targetKey, null, RelationCardinality.MANY_TO_ONE))
        : Optional.empty();
  }
}
