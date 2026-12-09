package org.gbif.pipelines.spark.dwcdp.mapping.definition;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.gbif.pipelines.spark.dwcdp.mapping.schema.SchemaGraph;
import org.gbif.pipelines.spark.util.TableLoader;

/** A plan-defined resource computed from physical inputs before its mapping paths execute. */
public record ComputedResource(
    String name,
    Set<String> columns,
    Map<String, List<String>> inputs,
    UnaryOperator<SchemaGraph> extendSchema,
    Function<TableLoader, Optional<Dataset<Row>>> load) {

  public ComputedResource {
    Objects.requireNonNull(name, "name");
    Objects.requireNonNull(extendSchema, "extendSchema");
    Objects.requireNonNull(load, "load");
    columns = Set.copyOf(columns);
    inputs =
        inputs.entrySet().stream()
            .collect(
                Collectors.toUnmodifiableMap(
                    Map.Entry::getKey, entry -> List.copyOf(entry.getValue())));
  }

  public static TableLoader loadRequested(
      TableLoader physical, List<ComputedResource> resources, Predicate<String> requested) {
    Map<String, Optional<Dataset<Row>>> computed = new HashMap<>();
    for (ComputedResource resource : resources) {
      if (requested.test(resource.name())) {
        computed.put(resource.name(), resource.load().apply(physical));
      }
    }
    if (computed.isEmpty()) {
      return physical;
    }
    return name -> computed.containsKey(name) ? computed.get(name) : physical.load(name);
  }
}
