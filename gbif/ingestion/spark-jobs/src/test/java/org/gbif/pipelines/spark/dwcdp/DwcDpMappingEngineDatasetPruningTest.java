package org.gbif.pipelines.spark.dwcdp;

import static org.gbif.pipelines.spark.dwcdp.DataPackageFixtures.resource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.InputStream;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.gbif.api.vocabulary.Extension;
import org.gbif.dwc.terms.DcTerm;
import org.gbif.dwc.terms.DwcTerm;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.spark.dwcdp.mapping.compilation.CompiledMapping;
import org.gbif.pipelines.spark.dwcdp.mapping.compilation.MappingDatasetScope;
import org.gbif.pipelines.spark.dwcdp.mapping.compilation.MappingInputRequirements;
import org.gbif.pipelines.spark.dwcdp.mapping.config.EventDwcaMapping;
import org.gbif.pipelines.spark.dwcdp.mapping.config.OccurrenceDwcaMapping;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.MappingPlan;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.ValueAggregation;
import org.gbif.pipelines.spark.dwcdp.mapping.engine.DwcDpMappingEngine;
import org.gbif.pipelines.spark.dwcdp.mapping.execution.MappingExecutionOutput;
import org.gbif.pipelines.spark.dwcdp.model.DataPackage;
import org.gbif.pipelines.spark.dwcdp.model.DataPackageField;
import org.gbif.pipelines.spark.dwcdp.model.DataPackageResource;
import org.gbif.pipelines.spark.util.MapperUtil;
import org.gbif.pipelines.spark.util.SparkTestSession;
import org.gbif.pipelines.spark.util.TableLoader;
import org.gbif.pipelines.spark.util.TestTableLoader;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class DwcDpMappingEngineDatasetPruningTest {

  private SparkSession spark;

  @BeforeAll
  void setupSpark(@TempDir Path checkpoints) {
    spark =
        SparkTestSession.createBuilder()
            .appName("DwcDpMappingEngineDatasetPruningTest")
            .getOrCreate();
    spark.sparkContext().setCheckpointDir(checkpoints.toUri().toString());
  }

  @AfterAll
  void teardownSpark() {
    spark.stop();
  }

  @Test
  void eventOnlyDatasetPrunesUnreachableBranchesBeforeInputAnalysis() {
    DwcDpMappingEngine engine = DwcDpMappingEngine.currentSchema();
    DataPackage dataPackage =
        DataPackageFixtures.withEvent("event_pk", "eventID", "eventDate", "country");
    var plan = EventDwcaMapping.current(engine.schemaGraph());

    CompiledMapping scoped = engine.compile(plan, dataPackage);
    MappingInputRequirements requirements = engine.inputRequirements(plan, dataPackage);

    assertTrue(scoped.extensions().isEmpty());
    assertEquals(Set.of("event"), requirements.resources().keySet());
    assertTrue(requirements.resource("event").columns().contains("event_pk"));
    assertTrue(requirements.resource("event").columns().contains("eventID"));
    assertTrue(requirements.resource("event").columns().contains("eventDate"));
    assertTrue(requirements.resource("event").columns().contains("country"));
  }

  @Test
  void eventOccurrenceDatasetKeepsOnlyReachableOccurrenceExtensionBranches() {
    DwcDpMappingEngine engine = DwcDpMappingEngine.currentSchema();
    DataPackage dataPackage = DataPackageFixtures.withEventAndOccurrence();
    var plan = EventDwcaMapping.current(engine.schemaGraph());

    CompiledMapping scoped = engine.compile(plan, dataPackage);
    MappingInputRequirements requirements = engine.inputRequirements(plan, dataPackage);

    assertEquals(Set.of("event", "occurrence"), requirements.resources().keySet());
    assertFalse(scoped.extensions().isEmpty());
    assertTrue(
        scoped.extensions().stream()
            .flatMap(extension -> extension.fragments().stream())
            .allMatch(
                fragment ->
                    fragment.sourceResource().equals("event")
                        || fragment.sourceResource().equals("occurrence")));

    assertTrue(
        scoped.extensions().stream()
            .noneMatch(
                extension -> extension.rowType().equals(Extension.DNA_DERIVED_DATA.getRowType())));
    assertFalse(requirements.usesResource("media"));
    assertFalse(requirements.usesResource("agent"));
    assertFalse(requirements.usesResource("protocol"));
    assertFalse(requirements.usesResource("material"));
  }

  @Test
  void datasetPlanUsesSamePrunedCompiledWinnerSetAsExecution() {
    DwcDpMappingEngine engine = DwcDpMappingEngine.currentSchema();
    DataPackage dataPackage = DataPackageFixtures.withEvent("event_pk", "eventID", "eventDate");
    var plan = EventDwcaMapping.current(engine.schemaGraph());

    String rendered = engine.targetPlanDetailed(plan, dataPackage);

    assertTrue(rendered.contains("View: dataset / detailed"));
    assertTrue(rendered.contains("event.eventDate"));
    assertFalse(rendered.contains("protocol.protocolDescription"));
    assertFalse(rendered.contains("agent.preferredAgentName"));
  }

  @Test
  void datasetColumnsAreHardExecutionBoundaries() {
    DwcDpMappingEngine engine = DwcDpMappingEngine.currentSchema();
    DataPackage dataPackage = DataPackageFixtures.withEvent("event_pk", "eventID");
    var plan = EventDwcaMapping.current(engine.schemaGraph());

    CompiledMapping scoped = engine.compile(plan, dataPackage);
    MappingInputRequirements requirements = engine.inputRequirements(plan, dataPackage);

    assertFalse(
        scoped.coreTargets().stream()
            .flatMap(producer -> producer.sources().stream())
            .anyMatch(source -> source.field().column().equals("eventDate")));
    assertFalse(requirements.resource("event").columns().contains("eventDate"));
  }

  @Test
  void missingDeclaredFilterColumnPrunesAcceptedIdentificationBranch() {
    DwcDpMappingEngine engine = DwcDpMappingEngine.currentSchema();
    DataPackage dataPackage =
        DataPackageFixtures.withEventOccurrenceAndIdentificationWithoutAcceptedFlag();
    var plan = EventDwcaMapping.current(engine.schemaGraph());

    CompiledMapping scoped = engine.compile(plan, dataPackage);
    MappingInputRequirements requirements = engine.inputRequirements(plan, dataPackage);

    assertFalse(
        requirements.resource("identification").columns().contains("isAcceptedIdentification"));
    assertFalse(
        scoped.extensions().stream()
            .flatMap(extension -> extension.fragments().stream())
            .flatMap(fragment -> fragment.relations().stream())
            .anyMatch(
                relation ->
                    relation.filter().requiredColumns().contains("isAcceptedIdentification")));
  }

  @Test
  void materialMediaFollowsIdentificationAndDerivationWithoutCopyingBulkImagesToOccurrences() {
    var descriptor = new DataPackage();
    descriptor.setResources(
        List.of(
            resource("event", "event", "event_pk", "eventID"),
            resource("occurrence", "occurrence", "occurrence_pk", "occurrenceID", "event_fk"),
            resource(
                "material",
                "material",
                "materialEntity_pk",
                "collectionEvent_fk",
                "derivedFromMaterialEntityID",
                "evidenceForOccurrenceID"),
            resource(
                "identification",
                "identification",
                "materialEntity_fk",
                "occurrence_fk",
                "media_fk"),
            resource("material-media", "material-media", "materialEntity_fk", "media_fk"),
            resource("media", "media", "media_pk", "accessURI")));
    var tables = new HashMap<String, Dataset<Row>>();
    addTable(tables, descriptor, "event", List.of(RowFactory.create("E", "event")));
    addTable(
        tables,
        descriptor,
        "occurrence",
        List.of(
            RowFactory.create("1", "occ-1", "E"),
            RowFactory.create("2", "occ-2", "E"),
            RowFactory.create("3", "occ-3", "E")));
    addTable(
        tables,
        descriptor,
        "material",
        List.of(
            RowFactory.create("bulk", "E", null, null),
            RowFactory.create("raw", null, "bulk", null),
            RowFactory.create("extract", null, "raw", null),
            RowFactory.create("single", "E", "single-child", null),
            RowFactory.create("single-child", null, "single", null),
            RowFactory.create("unidentified", "E", null, null),
            RowFactory.create("explicit", "E", null, "occ-3")));
    addTable(
        tables,
        descriptor,
        "identification",
        List.of(
            RowFactory.create("extract", "1", "identification-photo"),
            RowFactory.create("extract", "2", null),
            RowFactory.create("single-child", "2", null),
            RowFactory.create("single-child", "2", null),
            RowFactory.create("explicit", "1", null)));
    addTable(
        tables,
        descriptor,
        "material-media",
        List.of(
            RowFactory.create("bulk", "bulk-photo"),
            RowFactory.create("single", "single-photo"),
            RowFactory.create("unidentified", "unidentified-photo"),
            RowFactory.create("explicit", "explicit-photo")));
    addTable(
        tables,
        descriptor,
        "media",
        List.of(
            RowFactory.create("bulk-photo", "bulk-photo"),
            RowFactory.create("single-photo", "single-photo"),
            RowFactory.create("unidentified-photo", "unidentified-photo"),
            RowFactory.create("explicit-photo", "explicit-photo"),
            RowFactory.create("identification-photo", "identification-photo")));

    var engine = DwcDpMappingEngine.currentSchema();
    var loader = TestTableLoader.of(tables);
    var events =
        engine
            .execute(
                loader, multimediaOnly(EventDwcaMapping.current(engine.schemaGraph())), descriptor)
            .collectAsList();
    assertEquals(1, events.size());
    assertEquals(
        Set.of("bulk-photo", "unidentified-photo"),
        multimedia(events.get(0)).stream()
            .filter(row -> !row.containsKey(DwcTerm.occurrenceID.qualifiedName()))
            .map(row -> row.get(DcTerm.identifier.qualifiedName()))
            .collect(Collectors.toSet()));
    assertEquals(
        Map.of("single-photo", "occ-2", "explicit-photo", "occ-3", "identification-photo", "occ-1"),
        multimedia(events.get(0)).stream()
            .filter(row -> row.containsKey(DwcTerm.occurrenceID.qualifiedName()))
            .collect(
                Collectors.toMap(
                    row -> row.get(DcTerm.identifier.qualifiedName()),
                    row -> row.get(DwcTerm.occurrenceID.qualifiedName()))));

    var occurrences =
        engine
            .execute(
                loader,
                multimediaOnly(OccurrenceDwcaMapping.current(engine.schemaGraph())),
                descriptor)
            .collectAsList();
    assertEquals(
        Map.of(
            "occ-1",
            List.of("identification-photo"),
            "occ-2",
            List.of("single-photo"),
            "occ-3",
            List.of("explicit-photo")),
        occurrences.stream()
            .collect(
                Collectors.toMap(
                    ExtendedRecord::getId,
                    record ->
                        multimedia(record).stream()
                            .map(row -> row.get(DcTerm.identifier.qualifiedName()))
                            .toList())));
  }

  @Test
  void contextualMediaUsesTheEventMaterialOrExplicitInteractionParticipants() {
    var descriptor = new DataPackage();
    descriptor.setResources(
        List.of(
            resource("event", "event", "event_pk", "eventID", "geologicalContextID"),
            resource("occurrence", "occurrence", "occurrence_pk", "occurrenceID", "event_fk"),
            resource(
                "material",
                "material",
                "materialEntity_pk",
                "collectionEvent_fk",
                "derivedFromMaterialEntityID"),
            resource("identification", "identification", "materialEntity_fk", "occurrence_fk"),
            resource(
                "material-geological-context",
                "context-link",
                "materialEntity_fk",
                "geologicalContext_fk"),
            resource(
                "geological-context", "context", "geologicalContext_pk", "geologicalContextID"),
            resource(
                "geological-context-media", "context-media", "geologicalContext_fk", "media_fk"),
            resource(
                "organism-interaction",
                "interaction",
                "organismInteraction_pk",
                "event_fk",
                "subjectOccurrence_fk",
                "relatedOccurrenceID"),
            resource(
                "organism-interaction-media",
                "interaction-media",
                "organismInteraction_fk",
                "media_fk"),
            resource("media", "media", "media_pk", "accessURI")));
    var tables = new HashMap<String, Dataset<Row>>();
    addTable(tables, descriptor, "event", List.of(RowFactory.create("E", "event", "formation")));
    addTable(
        tables,
        descriptor,
        "occurrence",
        List.of(
            RowFactory.create("1", "occ-1", "E"),
            RowFactory.create("2", "occ-2", "E"),
            RowFactory.create("3", "occ-3", "E")));
    addTable(
        tables,
        descriptor,
        "material",
        List.of(
            RowFactory.create("specimen", "E", null),
            RowFactory.create("extract", null, "specimen"),
            RowFactory.create("bulk", "E", null)));
    addTable(
        tables,
        descriptor,
        "identification",
        List.of(
            RowFactory.create("extract", "1"),
            RowFactory.create("bulk", "1"),
            RowFactory.create("bulk", "2")));
    addTable(
        tables,
        descriptor,
        "material-geological-context",
        List.of(RowFactory.create("specimen", "C2"), RowFactory.create("bulk", "C3")));
    addTable(
        tables,
        descriptor,
        "geological-context",
        List.of(
            RowFactory.create("C1", "formation"),
            RowFactory.create("C2", "stratum"),
            RowFactory.create("C3", "outcrop")));
    addTable(
        tables,
        descriptor,
        "geological-context-media",
        List.of(
            RowFactory.create("C1", "formation-photo"),
            RowFactory.create("C2", "stratum-photo"),
            RowFactory.create("C3", "outcrop-photo")));
    addTable(
        tables,
        descriptor,
        "organism-interaction",
        List.of(
            RowFactory.create("I1", "E", "1", "occ-2"), RowFactory.create("I2", "E", null, null)));
    addTable(
        tables,
        descriptor,
        "organism-interaction-media",
        List.of(
            RowFactory.create("I1", "interaction-photo"),
            RowFactory.create("I2", "event-only-photo")));
    addTable(
        tables,
        descriptor,
        "media",
        List.of(
            RowFactory.create("formation-photo", "formation-photo"),
            RowFactory.create("stratum-photo", "stratum-photo"),
            RowFactory.create("outcrop-photo", "outcrop-photo"),
            RowFactory.create("interaction-photo", "interaction-photo"),
            RowFactory.create("event-only-photo", "event-only-photo")));

    var engine = DwcDpMappingEngine.currentSchema();
    var loader = TestTableLoader.of(tables);
    var eventPlan = multimediaOnly(EventDwcaMapping.current(engine.schemaGraph()));
    String computed = eventPlan.computedResources().get(0).name();
    assertFalse(engine.schemaGraph().hasResource(computed));
    assertFalse(MappingDatasetScope.from(descriptor).hasResource(computed));
    assertTrue(engine.inputRequirements(eventPlan, descriptor).usesResource(computed));
    var events = engine.execute(loader, eventPlan, descriptor).collectAsList();
    assertEquals(1, events.size());
    assertEquals(
        Map.of(
            "", Set.of("formation-photo", "event-only-photo", "outcrop-photo", "interaction-photo"),
            "occ-1", Set.of("stratum-photo", "interaction-photo"),
            "occ-2", Set.of("interaction-photo")),
        multimedia(events.get(0)).stream()
            .collect(
                Collectors.groupingBy(
                    row -> row.getOrDefault(DwcTerm.occurrenceID.qualifiedName(), ""),
                    Collectors.mapping(
                        row -> row.get(DcTerm.identifier.qualifiedName()), Collectors.toSet()))));

    var occurrences =
        engine
            .execute(
                loader,
                multimediaOnly(OccurrenceDwcaMapping.current(engine.schemaGraph())),
                descriptor)
            .collectAsList();
    assertEquals(
        Map.of(
            "occ-1", Set.of("formation-photo", "stratum-photo", "interaction-photo"),
            "occ-2", Set.of("formation-photo", "interaction-photo"),
            "occ-3", Set.of("formation-photo")),
        occurrences.stream()
            .collect(
                Collectors.toMap(
                    ExtendedRecord::getId,
                    record ->
                        multimedia(record).stream()
                            .map(row -> row.get(DcTerm.identifier.qualifiedName()))
                            .collect(Collectors.toSet()))));
  }

  private void addTable(
      Map<String, Dataset<Row>> tables, DataPackage descriptor, String name, List<Row> rows) {
    tables.put(
        name,
        spark.createDataFrame(rows, sparkSchema(descriptor.findResource(name).orElseThrow())));
  }

  private static List<Map<String, String>> multimedia(ExtendedRecord record) {
    return record.getExtensions().getOrDefault(Extension.MULTIMEDIA.getRowType(), List.of());
  }

  private static MappingPlan multimediaOnly(MappingPlan plan) {
    return new MappingPlan(
        plan.name(),
        plan.coreType(),
        plan.coreSourceResource(),
        plan.coreIdentity(),
        List.of(),
        List.of(),
        List.of(),
        plan.extensions().stream()
            .filter(extension -> extension.rowType().equals(Extension.MULTIMEDIA.getRowType()))
            .toList(),
        List.of(),
        plan.computedResources());
  }

  @Test
  void suppliedDatasetWithoutAcceptedIdentificationFlagExecutesProductionPath() throws Exception {
    DwcDpMappingEngine engine = DwcDpMappingEngine.currentSchema();
    DataPackage dataPackage = loadRegressionDataPackage();
    var plan = EventDwcaMapping.current(engine.schemaGraph());

    Map<String, Dataset<Row>> tables = new HashMap<>();
    for (DataPackageResource resource : dataPackage.getResources()) {
      StructType schema = sparkSchema(resource);
      List<Row> rows =
          switch (resource.getName()) {
            case "event" -> List.of(
                row(resource, Map.of("event_pk", "EPK-1", "eventDate", "2024-06-15")));
            case "occurrence" -> List.of(
                row(
                    resource,
                    Map.of(
                        "occurrence_pk", "OPK-1",
                        "occurrenceID", "OCC1",
                        "event_fk", "EPK-1",
                        "occurrenceStatus", "present")));
            case "identification" -> List.of(
                row(
                    resource,
                    Map.of(
                        "identification_pk", "IPK-1",
                        "identificationID", "ID1",
                        "occurrence_fk", "OPK-1",
                        "scientificName", "Parus major",
                        "typeStatus", "",
                        "identifiedBy", "Ada",
                        "dateIdentified", "2024-06-16")));
            default -> List.of();
          };
      tables.put(resource.getName(), spark.createDataFrame(rows, schema));
    }

    TableLoader loader = resource -> Optional.ofNullable(tables.get(resource));

    // This is deliberately the same engine entry point used by DwcDpVerbatimConverter.convert().
    // The regression is only considered covered once Spark materializes the complete Event plan.
    try (MappingExecutionOutput output = engine.executeWithMetrics(loader, plan, dataPackage)) {
      assertEquals(1, output.records().collectAsList().size());
    }
  }

  private DataPackage loadRegressionDataPackage() throws Exception {
    try (InputStream input =
        getClass()
            .getResourceAsStream(
                "/dwcdp/regression/missing-accepted-identification-datapackage.json")) {
      if (input == null) {
        throw new IllegalStateException("Regression datapackage fixture not found");
      }
      return MapperUtil.MAPPER.readValue(input, DataPackage.class);
    }
  }

  private StructType sparkSchema(DataPackageResource resource) {
    StructType schema = new StructType();
    for (DataPackageField field : resource.getSchema().getFields()) {
      schema = schema.add(field.getName(), sparkType(field.getType()), true);
    }
    return schema;
  }

  private org.apache.spark.sql.types.DataType sparkType(String type) {
    return switch (type) {
      case "integer" -> DataTypes.IntegerType;
      case "number" -> DataTypes.DoubleType;
      case "boolean" -> DataTypes.BooleanType;
      default -> DataTypes.StringType;
    };
  }

  private Row row(DataPackageResource resource, Map<String, Object> values) {
    Object[] ordered =
        resource.getSchema().getFields().stream()
            .map(field -> values.get(field.getName()))
            .toArray();
    return RowFactory.create(ordered);
  }

  @Test
  void optionalProtocolResourceDoesNotRemoveAssertionExtension() {
    DwcDpMappingEngine engine = DwcDpMappingEngine.currentSchema();
    DataPackage dataPackage = DataPackageFixtures.withEventAndAssertion();
    var plan = EventDwcaMapping.current(engine.schemaGraph());

    CompiledMapping scoped = engine.compile(plan, dataPackage);

    assertTrue(
        scoped.extensions().stream()
            .anyMatch(
                extension ->
                    extension
                        .rowType()
                        .equals(
                            org.gbif.pipelines.spark.dwcdp.mapping.config.AssertionMapping
                                .ROW_TYPE_EXTENDED_MEASUREMENT_OR_FACT)));
  }

  @Test
  void humboldtTargetFragmentFallsBackToPhysicalSurveyRowsWhenTargetTablesAreAbsent() {
    DwcDpMappingEngine engine = DwcDpMappingEngine.currentSchema();
    DataPackage dataPackage = DataPackageFixtures.withEventAndSurvey();
    var plan = EventDwcaMapping.current(engine.schemaGraph());

    CompiledMapping scoped = engine.compile(plan, dataPackage);

    var humboldt =
        scoped.extensions().stream()
            .filter(
                extension ->
                    extension
                        .rowType()
                        .equals(
                            org.gbif.pipelines.spark.dwcdp.mapping.config.HumboldtMapping
                                .ROW_TYPE_HUMBOLDT))
            .findFirst()
            .orElseThrow();
    var base =
        humboldt.fragments().stream()
            .filter(fragment -> fragment.name().equals("humboldt-survey-targets"))
            .findFirst()
            .orElseThrow();
    assertTrue(base.rowIdentity().isEmpty());
    assertTrue(base.relations().isEmpty());
  }

  @Test
  void datasetPruningPreservesPositionalAggregationSourceShape() {
    DwcDpMappingEngine engine = DwcDpMappingEngine.currentSchema();
    DataPackage dataPackage = DataPackageFixtures.withEvent("event_pk", "eventID");
    var plan = EventDwcaMapping.current(engine.schemaGraph());

    CompiledMapping scoped = engine.compile(plan, dataPackage);

    var georeference =
        scoped.coreTargetMerges().stream()
            .filter(
                merge -> merge.targetTerm().equals(DwcTerm.georeferenceProtocol.qualifiedName()))
            .flatMap(merge -> merge.producers().stream())
            .filter(
                producer ->
                    producer.aggregation() instanceof ValueAggregation.PreferredLabeledOrFallback)
            .findFirst()
            .orElseThrow();

    assertTrue(georeference.sources().size() >= 4);
  }

  @Test
  void humboldtEnrichPlanKeepsExactlyOneRowDefiningFragmentWhenTargetsExist() {
    DwcDpMappingEngine engine = DwcDpMappingEngine.currentSchema();
    DataPackage dataPackage =
        DataPackageFixtures.withEventOccurrenceOrganismMediaAssertionAndSurvey();
    var plan = EventDwcaMapping.current(engine.schemaGraph());

    CompiledMapping scoped = engine.compile(plan, dataPackage);

    var humboldt =
        scoped.extensions().stream()
            .filter(
                extension ->
                    extension
                        .rowType()
                        .equals(
                            org.gbif.pipelines.spark.dwcdp.mapping.config.HumboldtMapping
                                .ROW_TYPE_HUMBOLDT))
            .findFirst()
            .orElseThrow();

    assertEquals(
        1,
        humboldt.fragments().stream()
            .filter(fragment -> fragment.rowIdentity().isPresent())
            .count());
    assertTrue(
        humboldt.fragments().stream()
            .anyMatch(fragment -> fragment.name().equals("humboldt-survey-targets")));
  }
}
