package org.gbif.pipelines.spark.dwcdp.mapping.config;

import org.gbif.dwc.terms.DwcTerm;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.ExtensionFragmentBuilder;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.FieldRef;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.MappingPath;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.TargetFieldMapping;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.ValueExpression;

/** Adds the DwC-A Event-core escape-hatch marker for extension rows owned by an Occurrence. */
final class OccurrenceExtensionRouting {

  private OccurrenceExtensionRouting() {}

  static void addOccurrenceId(ExtensionFragmentBuilder builder, MappingPath occurrence) {
    addOccurrenceId(builder, occurrence.field("occurrenceID"), occurrence.field("occurrence_pk"));
  }

  static void addOccurrenceId(ExtensionFragmentBuilder builder, FieldRef id, FieldRef key) {
    builder.field(
        TargetFieldMapping.expression(DwcTerm.occurrenceID.qualifiedName(), occurrenceId(id, key)));
  }

  static ValueExpression occurrenceId(MappingPath occurrence) {
    return occurrenceId(occurrence.field("occurrenceID"), occurrence.field("occurrence_pk"));
  }

  private static ValueExpression occurrenceId(FieldRef id, FieldRef key) {
    return ValueExpression.firstNonBlank(
        ValueExpression.field(id),
        ValueExpression.concat(
            ValueExpression.literal("gbif:dwcdp:occurrence:occurrence_pk:"),
            ValueExpression.field(key)));
  }
}
