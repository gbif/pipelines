package org.gbif.pipelines.spark.dwcdp.mapping.schema;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.gbif.dwc.terms.DcTerm;
import org.gbif.dwc.terms.DwcTerm;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.spark.dwcdp.mapping.config.AssertionMapping;
import org.gbif.pipelines.spark.dwcdp.mapping.config.EventDwcaMapping;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.MappingPlan;
import org.gbif.pipelines.spark.dwcdp.mapping.engine.DwcDpMappingEngine;
import org.gbif.pipelines.spark.dwcdp.model.DataPackage;
import org.gbif.pipelines.spark.dwcdp.model.DataPackageField;
import org.gbif.pipelines.spark.dwcdp.model.DataPackageResource;
import org.gbif.pipelines.spark.dwcdp.model.DataPackageSchema;
import org.gbif.pipelines.spark.util.MapperUtil;
import org.gbif.pipelines.spark.util.SparkTestSession;
import org.gbif.pipelines.spark.util.TestTableLoader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ReleaseTableMappingTest {

  @Test
  void eventPoliciesRequireAgreementAndGeologyUsesMaterialOwnership(@TempDir Path checkpoints)
      throws IOException {
    var engine = new DwcDpMappingEngine(schemaWithReleaseTables());
    var canonical = EventDwcaMapping.current(engine.schemaGraph());
    var plan =
        new MappingPlan(
            canonical.name(),
            canonical.coreType(),
            canonical.coreSourceResource(),
            canonical.coreIdentity(),
            List.of(),
            canonical.coreFragments().stream()
                .filter(fragment -> fragment.name().equals("event-usage-policy"))
                .toList(),
            canonical.coreTargetMerges().stream()
                .filter(
                    merge ->
                        Set.of(
                                DcTerm.license.qualifiedName(),
                                DcTerm.rightsHolder.qualifiedName(),
                                DcTerm.accessRights.qualifiedName())
                            .contains(merge.targetTerm()))
                .toList(),
            canonical.extensions().stream()
                .filter(
                    extension ->
                        extension
                            .rowType()
                            .equals(AssertionMapping.ROW_TYPE_EXTENDED_MEASUREMENT_OR_FACT))
                .toList(),
            List.of(),
            canonical.computedResources());

    try (var spark =
        SparkTestSession.createBuilder().appName("ReleaseTableMappingTest").getOrCreate()) {
      spark.sparkContext().setCheckpointDir(checkpoints.toUri().toString());
      Map<String, Dataset<Row>> tables = new HashMap<>();
      tables.put(
          "event",
          table(
              spark,
              List.of(RowFactory.create("E1", "event-1"), RowFactory.create("E2", "event-2")),
              "event_pk",
              "eventID"));
      tables.put(
          "event-usage-policy",
          table(
              spark,
              List.of(
                  RowFactory.create("E1", "P1"),
                  RowFactory.create("E1", "P2"),
                  RowFactory.create("E2", "P2"),
                  RowFactory.create("E2", "P3")),
              "event_fk",
              "usagePolicy_fk"));
      tables.put(
          "usage-policy",
          table(
              spark,
              List.of(
                  RowFactory.create("P1", "license-a", "Museum"),
                  RowFactory.create("P2", "license-a", "Museum"),
                  RowFactory.create("P3", "license-b", "Museum")),
              "usagePolicy_pk",
              "license",
              "rightsHolder"));
      tables.put(
          "occurrence",
          table(
              spark,
              List.of(RowFactory.create("O1", "occurrence", "E1")),
              "occurrence_pk",
              "occurrenceID",
              "event_fk"));
      tables.put(
          "material",
          table(
              spark,
              List.of(
                  RowFactory.create("M1", "occurrence", "E1"),
                  RowFactory.create("M2", null, "E1"),
                  RowFactory.create("M3", null, "E1")),
              "materialEntity_pk",
              "evidenceForOccurrenceID",
              "collectionEvent_fk"));
      tables.put(
          "geological-material",
          table(
              spark,
              List.of(
                  RowFactory.create("M1", "Quartz", "SiO2"),
                  RowFactory.create("M2", "Calcite", null),
                  RowFactory.create("M3", " ", null)),
              "materialEntity_fk",
              "geologicalMaterialNames",
              "measuredChemistry"));

      var records =
          engine
              .execute(TestTableLoader.of(tables), plan, descriptor(tables))
              .collectAsList()
              .stream()
              .collect(Collectors.toMap(ExtendedRecord::getId, Function.identity()));
      var agreed = records.get("event-1");
      var conflicting = records.get("event-2");
      assertEquals("license-a", agreed.getCoreTerms().get(DcTerm.license.qualifiedName()));
      assertFalse(conflicting.getCoreTerms().containsKey(DcTerm.license.qualifiedName()));
      assertEquals("Museum", conflicting.getCoreTerms().get(DcTerm.rightsHolder.qualifiedName()));

      var facts =
          agreed.getExtensions().get(AssertionMapping.ROW_TYPE_EXTENDED_MEASUREMENT_OR_FACT);
      assertEquals(3, facts.size());
      assertEquals(
          Map.of("Quartz", "occurrence", "SiO2", "occurrence", "Calcite", ""),
          facts.stream()
              .collect(
                  Collectors.toMap(
                      row -> row.get(DwcTerm.measurementValue.qualifiedName()),
                      row -> row.getOrDefault(DwcTerm.occurrenceID.qualifiedName(), ""))));
    }
  }

  private static SchemaGraph schemaWithReleaseTables() throws IOException {
    String base = "schemas/1.0_DEV/";
    return new DwcDpSchemaLoader()
        .loadBundle(
            path -> {
              if (path.equals("event-usage-policy.json")) {
                return """
            {"name":"event-usage-policy","fields":[{"name":"event_fk"},{"name":"usagePolicy_fk"}],
             "foreignKeys":[
               {"fields":"event_fk","reference":{"resource":"event","fields":"event_pk"}},
               {"fields":"usagePolicy_fk","reference":{"resource":"usage-policy","fields":"usagePolicy_pk"}}]}
            """;
              }
              if (path.equals("geological-material.json")) {
                return """
            {"name":"geological-material","fields":[{"name":"materialEntity_fk","constraints":{"unique":true}},
                {"name":"geologicalMaterialNames"},{"name":"measuredChemistry"}],
             "foreignKeys":[
               {"fields":"materialEntity_fk","reference":{"resource":"material","fields":"materialEntity_pk"}}]}
            """;
              }
              try (var stream =
                  ReleaseTableMappingTest.class.getClassLoader().getResourceAsStream(base + path)) {
                if (stream == null) {
                  throw new IOException("Missing schema fixture " + path);
                }
                String content = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
                if (!path.equals("index.json")) {
                  return content;
                }
                ObjectNode index = (ObjectNode) MapperUtil.MAPPER.readTree(content);
                index.withArray("tableSchemas").addObject().put("url", "event-usage-policy.json");
                index.withArray("tableSchemas").addObject().put("url", "geological-material.json");
                return index.toString();
              }
            });
  }

  private static Dataset<Row> table(SparkSession spark, List<Row> rows, String... columns) {
    StructType schema = new StructType();
    for (String column : columns) {
      schema = schema.add(column, DataTypes.StringType);
    }
    return spark.createDataFrame(rows, schema);
  }

  private static DataPackage descriptor(Map<String, Dataset<Row>> tables) {
    DataPackage descriptor = new DataPackage();
    tables.forEach(
        (name, rows) -> {
          var resource = new DataPackageResource();
          resource.setName(name);
          resource.setSchema(new DataPackageSchema());
          for (String column : rows.columns()) {
            var field = new DataPackageField();
            field.setName(column);
            resource.getSchema().getFields().add(field);
          }
          descriptor.getResources().add(resource);
        });
    return descriptor;
  }
}
