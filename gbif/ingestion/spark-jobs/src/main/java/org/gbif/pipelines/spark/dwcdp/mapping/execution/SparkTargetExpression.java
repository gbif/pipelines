package org.gbif.pipelines.spark.dwcdp.mapping.execution;

import static org.apache.spark.sql.functions.array;
import static org.apache.spark.sql.functions.array_distinct;
import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.collect_list;
import static org.apache.spark.sql.functions.concat;
import static org.apache.spark.sql.functions.concat_ws;
import static org.apache.spark.sql.functions.filter;
import static org.apache.spark.sql.functions.first;
import static org.apache.spark.sql.functions.flatten;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.max;
import static org.apache.spark.sql.functions.min;
import static org.apache.spark.sql.functions.size;
import static org.apache.spark.sql.functions.sort_array;
import static org.apache.spark.sql.functions.struct;
import static org.apache.spark.sql.functions.transform;
import static org.apache.spark.sql.functions.trim;
import static org.apache.spark.sql.functions.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import org.apache.spark.sql.Column;
import org.gbif.pipelines.spark.dwcdp.mapping.compilation.CompiledTargetProducer;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.FieldRef;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.TargetFieldMapping;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.ValueAggregation;

/** Shared Spark interpretation of one compiled target producer. */
final class SparkTargetExpression {

  private SparkTargetExpression() {}

  static Column row(CompiledTargetProducer target, Function<FieldRef, Column> fields) {
    if (target.expressionValue()) {
      return SparkValueExpression.build(target.expression(), fields);
    }
    List<Column> sources =
        target.sources().stream().map(source -> fields.apply(source.field())).toList();
    return row(target, sources);
  }

  static Column row(CompiledTargetProducer target, List<Column> sources) {
    if (target.sourceMode() == TargetFieldMapping.SourceMode.ONE_OF
        && target.aggregation() instanceof ValueAggregation.FirstNonNull) {
      return coalesce(sources.toArray(Column[]::new));
    }
    if (target.aggregation() instanceof ValueAggregation.Consensus) {
      return coalesce(
          sources.stream()
              .map(source -> trim(source.cast("string")))
              .map(value -> when(value.notEqual(""), value))
              .toArray(Column[]::new));
    }
    if (target.aggregation() instanceof ValueAggregation.ExactlyOne && sources.size() == 1) {
      return sources.get(0);
    }
    if (target.aggregation() instanceof ValueAggregation.LabeledOrFallback labeled) {
      if (sources.size() < 3) {
        throw new IllegalArgumentException(
            "LabeledOrFallback requires [label, name, fallback...] sources for "
                + target.targetTerm());
      }
      Column labeledValue =
          when(
                  sources.get(0).isNotNull().and(sources.get(1).isNotNull()),
                  concat(sources.get(0), lit(labeled.separator()), sources.get(1)))
              .otherwise(sources.get(2));
      if (sources.size() == 3) {
        return labeledValue;
      }
      List<Column> fallback = new ArrayList<>();
      fallback.add(labeledValue);
      fallback.addAll(sources.subList(3, sources.size()));
      return coalesce(fallback.toArray(Column[]::new));
    }
    if (target.aggregation() instanceof ValueAggregation.PreferredLabeledOrFallback labeled) {
      if (sources.size() < 4) {
        throw new IllegalArgumentException(
            "PreferredLabeledOrFallback requires [preferred, label, name, fallback...] sources for "
                + target.targetTerm());
      }
      Column labeledValue =
          when(
                  sources.get(1).isNotNull().and(sources.get(2).isNotNull()),
                  concat(sources.get(1), lit(labeled.separator()), sources.get(2)))
              .otherwise(sources.get(3));
      List<Column> values = new ArrayList<>();
      values.add(sources.get(0));
      values.add(labeledValue);
      values.addAll(sources.subList(4, sources.size()));
      return coalesce(values.toArray(Column[]::new));
    }

    throw new UnsupportedOperationException(
        "Unsupported row-level target aggregation for "
            + target.targetTerm()
            + ": "
            + target.aggregation());
  }

  static Column aggregate(
      CompiledTargetProducer target,
      List<Column> sources,
      Optional<Column> contributionIdentity,
      Optional<Column> orderBy) {
    if (target.expressionValue()) {
      throw new UnsupportedOperationException(
          "Row-level ValueExpression cannot be aggregated directly for target "
              + target.targetTerm()
              + ". Evaluate it row-wise first with SparkTargetExpression.row(...) and apply the "
              + "enclosing aggregation to that result (for example first(..., true) for a "
              + "FirstNonNull merge).");
    }
    if (target.sourceMode() == TargetFieldMapping.SourceMode.ONE_OF
        && target.aggregation() instanceof ValueAggregation.FirstNonNull) {
      return first(coalesce(sources.toArray(Column[]::new)), true);
    }

    if (target.aggregation() instanceof ValueAggregation.Consensus) {
      Column value = row(target, sources);
      Column minimum = min(value);
      return when(minimum.equalTo(max(value)), minimum);
    }

    // These aggregations define how one physical row is composed into a target value.
    // Fragment materialization may still need to collapse multiple physical rows to one
    // (parent,row) contribution, so evaluate the row semantics first and then take the first
    // non-null composed value.
    if (target.aggregation() instanceof ValueAggregation.ExactlyOne
        || target.aggregation() instanceof ValueAggregation.LabeledOrFallback
        || target.aggregation() instanceof ValueAggregation.PreferredLabeledOrFallback) {
      return first(row(target, sources), true);
    }

    if (target.aggregation() instanceof ValueAggregation.Delimited delimited) {
      Column values;
      if (contributionIdentity.isPresent() || orderBy.isPresent()) {
        List<Column> contributionEntries = new ArrayList<>();
        for (Column source : sources) {
          List<Column> fields = new ArrayList<>();
          orderBy.ifPresent(order -> fields.add(order.as("order")));
          contributionIdentity.ifPresent(identity -> fields.add(identity.as("identity")));
          fields.add(source.cast("string").as("value"));
          contributionEntries.add(struct(fields.toArray(Column[]::new)));
        }

        Column contributions =
            flatten(collect_list(array(contributionEntries.toArray(Column[]::new))));
        if (contributionIdentity.isPresent()) {
          contributions = array_distinct(contributions);
        }
        if (orderBy.isPresent()) {
          contributions = sort_array(contributions);
        }

        values = transform(contributions, entry -> entry.getField("value"));
        values = filter(values, Column::isNotNull);
        if (delimited.distinct()) {
          values = array_distinct(values);
        }
        if (orderBy.isEmpty()) {
          values = sort_array(values);
        }
      } else {
        values = flatten(collect_list(array(sources.toArray(Column[]::new))));
        values = filter(values, Column::isNotNull);
        if (delimited.distinct()) {
          values = array_distinct(values);
        }
        values = sort_array(values);
      }

      return when(size(values).gt(0), concat_ws(delimited.delimiter(), values));
    }

    throw new UnsupportedOperationException(
        "Spark aggregate execution does not support target producer "
            + target.owner()
            + " -> "
            + target.targetTerm()
            + " [sourceMode="
            + target.sourceMode()
            + ", aggregation="
            + target.aggregation()
            + ", aggregationType="
            + target.aggregation().getClass().getSimpleName()
            + "]. The mapping compiled successfully, but this aggregation has no Spark aggregate "
            + "implementation. If the aggregation describes row-value composition, implement it "
            + "in row(...) and reduce that result explicitly; if it describes multi-row reduction, "
            + "add corresponding aggregate(...) semantics.");
  }
}
