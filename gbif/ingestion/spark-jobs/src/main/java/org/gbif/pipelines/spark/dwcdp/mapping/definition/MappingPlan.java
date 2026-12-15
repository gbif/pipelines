package org.gbif.pipelines.spark.dwcdp.mapping.definition;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import org.gbif.pipelines.spark.dwcdp.mapping.schema.SchemaGraph;

/** Complete mapping output shape for one DwC-A core choice. */
public record MappingPlan(
    String name,
    CoreType coreType,
    String coreSourceResource,
    Optional<TargetFieldMapping> coreIdentity,
    List<TargetFieldMapping> coreFields,
    List<CoreFragment> coreFragments,
    List<TargetMerge> coreTargetMerges,
    List<ExtensionMapping> extensions,
    List<NestedExtensionContext> nestedExtensionContexts,
    List<ComputedResource> computedResources) {

  public MappingPlan(
      String name,
      CoreType coreType,
      String coreSourceResource,
      Optional<TargetFieldMapping> coreIdentity,
      List<TargetFieldMapping> coreFields,
      List<CoreFragment> coreFragments,
      List<TargetMerge> coreTargetMerges,
      List<ExtensionMapping> extensions) {
    this(
        name,
        coreType,
        coreSourceResource,
        coreIdentity,
        coreFields,
        coreFragments,
        coreTargetMerges,
        extensions,
        List.of());
  }

  public MappingPlan(
      String name,
      CoreType coreType,
      String coreSourceResource,
      Optional<TargetFieldMapping> coreIdentity,
      List<TargetFieldMapping> coreFields,
      List<CoreFragment> coreFragments,
      List<TargetMerge> coreTargetMerges,
      List<ExtensionMapping> extensions,
      List<NestedExtensionContext> nestedExtensionContexts) {
    this(
        name,
        coreType,
        coreSourceResource,
        coreIdentity,
        coreFields,
        coreFragments,
        coreTargetMerges,
        extensions,
        nestedExtensionContexts,
        List.of());
  }

  public SchemaGraph schemaGraph(SchemaGraph base) {
    SchemaGraph graph = base;
    for (ComputedResource resource : computedResources) {
      graph = resource.extendSchema().apply(graph);
    }
    return graph;
  }

  public MappingPlan {
    Objects.requireNonNull(name, "name");
    Objects.requireNonNull(coreType, "coreType");
    Objects.requireNonNull(coreSourceResource, "coreSourceResource");
    coreIdentity = coreIdentity == null ? Optional.empty() : coreIdentity;
    coreFields = List.copyOf(coreFields);
    coreFragments = List.copyOf(coreFragments);
    coreTargetMerges = List.copyOf(coreTargetMerges);
    extensions = List.copyOf(extensions);
    nestedExtensionContexts = List.copyOf(nestedExtensionContexts);
    computedResources = List.copyOf(computedResources);
  }
}
