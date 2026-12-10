package org.gbif.pipelines.spark.dwcdp.mapping.config;

import static org.gbif.pipelines.spark.dwcdp.mapping.definition.CoreFragmentBuilder.coreFragment;

import java.util.ArrayList;
import org.gbif.dwc.terms.DcTerm;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.CoreFragmentBuilder;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.FieldRef;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.MappingPath;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.MappingPlanBuilder;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.TargetFieldMapping;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.ValueAggregation;
import org.gbif.pipelines.spark.dwcdp.mapping.schema.SchemaGraph;

/** Projects agreed policy values onto the Event record that the policies apply to. */
final class EventUsagePolicyMapping {
  private static final String JUNCTION = "event-usage-policy";
  private static final String POLICY = "usage-policy";

  private EventUsagePolicyMapping() {}

  static void addTo(MappingPlanBuilder plan, SchemaGraph graph) {
    if (!graph.relations("event", JUNCTION).stream()
            .anyMatch(relation -> "event_fk".equals(relation.targetColumn()))
        || !graph.relations(JUNCTION, POLICY).stream()
            .anyMatch(relation -> "usagePolicy_fk".equals(relation.sourceColumn()))) {
      return;
    }

    MappingPath event = MappingPath.root(graph, "event");
    MappingPath link = event.join(JUNCTION).via("event_fk").optional().fanOut();
    MappingPath policy = link.join(POLICY).via("usagePolicy_fk").optional().exactlyOne();
    boolean holderLink =
        graph.relations(POLICY, "agent").stream()
                .anyMatch(relation -> "rightsHolder_fk".equals(relation.sourceColumn()))
            && graph.hasColumn("agent", "preferredAgentName");
    MappingPath holder =
        holderLink ? policy.join("agent").via("rightsHolder_fk").optional().exactlyOne() : policy;
    CoreFragmentBuilder fragment = coreFragment("event-usage-policy", holder);

    for (DcTerm term : new DcTerm[] {DcTerm.license, DcTerm.rightsHolder, DcTerm.accessRights}) {
      String field = term.simpleName();
      boolean hasPolicyField = graph.hasColumn(POLICY, field);
      boolean hasHolderName = term == DcTerm.rightsHolder && holderLink;
      if (!hasPolicyField && !hasHolderName) {
        continue;
      }
      var sources = new ArrayList<FieldRef>();
      if (hasPolicyField) {
        sources.add(policy.field(field));
      }
      if (hasHolderName) {
        sources.add(holder.field("preferredAgentName"));
      }
      fragment.field(
          TargetFieldMapping.oneOf(
              term.qualifiedName(),
              ValueAggregation.consensus(),
              sources.toArray(FieldRef[]::new)));
      // Core merges reduce the policy contributions before combining them with any direct field.
      plan.mergeCoreTarget(term.qualifiedName(), ValueAggregation.firstNonNull());
    }
    plan.importCoreFragment(fragment.build());
  }
}
