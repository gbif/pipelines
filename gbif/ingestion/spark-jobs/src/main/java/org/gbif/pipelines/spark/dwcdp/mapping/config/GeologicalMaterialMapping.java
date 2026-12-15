package org.gbif.pipelines.spark.dwcdp.mapping.config;

import static org.gbif.pipelines.spark.dwcdp.mapping.definition.ExtensionFragmentBuilder.extensionFragment;
import static org.gbif.pipelines.spark.dwcdp.mapping.definition.ValueExpression.concat;
import static org.gbif.pipelines.spark.dwcdp.mapping.definition.ValueExpression.field;
import static org.gbif.pipelines.spark.dwcdp.mapping.definition.ValueExpression.literal;

import java.util.ArrayList;
import java.util.List;
import org.gbif.dwc.terms.DwcTerm;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.ExtensionFragment;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.ExtensionFragmentBuilder;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.FieldRef;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.FilterExpression;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.MappingPath;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.TargetFieldMapping;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.ValueAggregation;
import org.gbif.pipelines.spark.dwcdp.mapping.schema.SchemaGraph;

/** Projects geological material descriptions as Extended Measurement or Fact rows. */
final class GeologicalMaterialMapping {
  private static final String GEOLOGY = "geological-material";
  private static final List<Fact> FACTS =
      List.of(
          new Fact("geologicalMaterialNames", "Geological material names"),
          new Fact("measuredChemistry", "Measured chemistry"));

  private GeologicalMaterialMapping() {}

  static List<ExtensionFragment> fragments(SchemaGraph graph, boolean eventCore) {
    if (graph.relations("material", GEOLOGY).stream()
        .noneMatch(relation -> MaterialOwnership.MATERIAL_KEY.equals(relation.targetColumn()))) {
      return List.of();
    }

    MappingPath occurrence = MappingPath.root(graph, "occurrence");
    MappingPath evidence = OccurrenceEnrichment.evidenceMaterialPath(graph, occurrence);
    MappingPath owner = MappingPath.root(graph, MaterialOwnership.RESOURCE);
    MappingPath inferred =
        owner.join("material").via(MaterialOwnership.MATERIAL_KEY).optional().exactlyOne();
    List<ExtensionFragment> fragments = new ArrayList<>();
    for (Fact fact : FACTS) {
      if (!graph.hasColumn(GEOLOGY, fact.column())) {
        continue;
      }

      ExtensionFragmentBuilder explicit =
          fact(graph, evidence, fact, "evidence", eventCore ? "event_fk" : "occurrence_pk");
      ExtensionFragmentBuilder derived =
          fact(
              graph,
              inferred,
              fact,
              "resolved",
              eventCore ? MaterialOwnership.EVENT_KEY : MaterialOwnership.OCCURRENCE_KEY);
      if (eventCore) {
        OccurrenceExtensionRouting.addOccurrenceId(explicit, occurrence);
        OccurrenceExtensionRouting.addOccurrenceId(
            derived,
            owner.field(MaterialOwnership.OCCURRENCE_ID),
            owner.field(MaterialOwnership.OCCURRENCE_KEY));
      }
      fragments.add(explicit.build());
      fragments.add(derived.build());
    }
    return List.copyOf(fragments);
  }

  private static ExtensionFragmentBuilder fact(
      SchemaGraph graph, MappingPath material, Fact fact, String route, String scope) {
    MappingPath geology =
        material
            .join(GEOLOGY)
            .via(MaterialOwnership.MATERIAL_KEY)
            .filter(FilterExpression.isNotBlank(fact.column()))
            .optional()
            .fanOut();

    boolean protocolLink =
        "measuredChemistry".equals(fact.column())
            && graph.relations(GEOLOGY, "protocol").stream()
                .anyMatch(
                    relation -> "mineralogicalAnalysisProtocol_fk".equals(relation.sourceColumn()))
            && graph.hasColumn("protocol", "protocolDescription");
    MappingPath terminal =
        protocolLink
            ? geology
                .join("protocol")
                .via("mineralogicalAnalysisProtocol_fk")
                .optional()
                .exactlyOne()
            : geology;

    ExtensionFragmentBuilder builder =
        extensionFragment(
                route + "-" + GEOLOGY + "-" + fact.column(),
                AssertionMapping.ROW_TYPE_EXTENDED_MEASUREMENT_OR_FACT,
                terminal)
            .scopeKey(scope)
            .rowIdentity(geology.field(MaterialOwnership.MATERIAL_KEY))
            .field(
                TargetFieldMapping.expression(
                    DwcTerm.measurementID.qualifiedName(),
                    concat(
                        literal("gbif:dwcdp:geological-material:"),
                        field(geology.field(MaterialOwnership.MATERIAL_KEY)),
                        literal(":" + fact.column()))))
            .field(
                TargetFieldMapping.expression(
                    DwcTerm.measurementType.qualifiedName(), literal(fact.label())))
            .field(
                TargetFieldMapping.expression(
                    TargetTerms.resolve("measurementTypeID"),
                    literal("http://rs.tdwg.org/dwc/terms/" + fact.column())))
            .field(
                TargetFieldMapping.oneOf(
                    DwcTerm.measurementValue.qualifiedName(),
                    ValueAggregation.firstNonNull(),
                    geology.field(fact.column())));

    if ("measuredChemistry".equals(fact.column())) {
      List<FieldRef> methods = new ArrayList<>();
      if (graph.hasColumn(GEOLOGY, "mineralogicalAnalysisProtocol")) {
        methods.add(geology.field("mineralogicalAnalysisProtocol"));
      }
      if (protocolLink) {
        methods.add(terminal.field("protocolDescription"));
      }
      addOptional(builder, DwcTerm.measurementMethod, methods);
      addOptional(
          builder,
          DwcTerm.measurementRemarks,
          List.of("chemistryRemarks", "measuredChemistrySource").stream()
              .filter(column -> graph.hasColumn(GEOLOGY, column))
              .map(geology::field)
              .toList());
    }
    return builder;
  }

  private static void addOptional(
      ExtensionFragmentBuilder builder, DwcTerm term, List<FieldRef> fields) {
    if (!fields.isEmpty()) {
      builder.field(
          TargetFieldMapping.oneOf(
              term.qualifiedName(),
              ValueAggregation.firstNonNull(),
              fields.toArray(FieldRef[]::new)));
    }
  }

  private record Fact(String column, String label) {}
}
