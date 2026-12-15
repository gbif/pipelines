package org.gbif.pipelines.spark.dwcdp.mapping.engine;

import java.util.Objects;
import java.util.Optional;
import org.apache.spark.sql.Dataset;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.spark.dwcdp.mapping.compilation.CompiledMapping;
import org.gbif.pipelines.spark.dwcdp.mapping.compilation.CompiledMappingDatasetPruner;
import org.gbif.pipelines.spark.dwcdp.mapping.compilation.MappingCompiler;
import org.gbif.pipelines.spark.dwcdp.mapping.compilation.MappingDatasetScope;
import org.gbif.pipelines.spark.dwcdp.mapping.compilation.MappingInputRequirements;
import org.gbif.pipelines.spark.dwcdp.mapping.compilation.MappingInputRequirementsAnalyzer;
import org.gbif.pipelines.spark.dwcdp.mapping.compilation.MappingTraceRenderer;
import org.gbif.pipelines.spark.dwcdp.mapping.compilation.TargetMappingPlanRenderer;
import org.gbif.pipelines.spark.dwcdp.mapping.compilation.TargetMappingPlanRenderer.Detail;
import org.gbif.pipelines.spark.dwcdp.mapping.compilation.TargetMappingPlanReport;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.ComputedResource;
import org.gbif.pipelines.spark.dwcdp.mapping.definition.MappingPlan;
import org.gbif.pipelines.spark.dwcdp.mapping.execution.ExecutionMetricsCollector;
import org.gbif.pipelines.spark.dwcdp.mapping.execution.MappingExecutionOutput;
import org.gbif.pipelines.spark.dwcdp.mapping.execution.ProjectedTableLoader;
import org.gbif.pipelines.spark.dwcdp.mapping.execution.SparkExtendedRecordExecutor;
import org.gbif.pipelines.spark.dwcdp.mapping.schema.DwcDpSchemaLoader;
import org.gbif.pipelines.spark.dwcdp.mapping.schema.SchemaGraph;
import org.gbif.pipelines.spark.dwcdp.model.DataPackage;
import org.gbif.pipelines.spark.util.TableLoader;

/**
 * Runtime boundary for declarative DwC-DP -> DwC-A mappings.
 *
 * <p>The engine first compiles configuration against the selected DwC-DP schema. The resulting
 * {@link CompiledMapping} is engine-neutral and inspectable; Spark execution consumes that compiled
 * form rather than re-deriving source identity from raw column names.
 */
public final class DwcDpMappingEngine {
  private final SchemaGraph schemaGraph;
  private final MappingCompiler compiler;

  public DwcDpMappingEngine(SchemaGraph schemaGraph) {
    this.schemaGraph = Objects.requireNonNull(schemaGraph, "schemaGraph");
    this.compiler = new MappingCompiler(this.schemaGraph);
  }

  /** Engine backed by the classpath bundle marked {@code isLatest=true}. */
  public static DwcDpMappingEngine forPackage(DataPackage dataPackage) {
    return new DwcDpMappingEngine(new DwcDpSchemaLoader().forPackage(dataPackage));
  }

  public static DwcDpMappingEngine currentSchema() {
    return new DwcDpMappingEngine(new DwcDpSchemaLoader().current());
  }

  public SchemaGraph schemaGraph() {
    return schemaGraph;
  }

  /** Returns the schema-resolved governing mapping without executing Spark. */
  public CompiledMapping compile(MappingPlan plan) {
    return compiler.compile(Objects.requireNonNull(plan, "plan"));
  }

  /**
   * Returns the canonical compiled mapping pruned to resources and columns declared by one dataset.
   * Canonical producer precedence is resolved before dataset pruning.
   */
  public CompiledMapping compile(MappingPlan plan, DataPackage dataPackage) {
    CompiledMapping compiled = compile(plan);
    return new CompiledMappingDatasetPruner()
        .prune(compiled, MappingDatasetScope.from(dataPackage, plan.computedResources()));
  }

  /** Human-readable full mapping trace, including all configured branches and schema paths. */
  public String trace(MappingPlan plan) {
    return MappingTraceRenderer.render(compile(plan));
  }

  /** Structured compact target-first report across the complete official schema. */
  public TargetMappingPlanReport targetPlanReport(MappingPlan plan) {
    return TargetMappingPlanReport.from(compile(plan), Optional.empty(), Detail.COMPACT);
  }

  /** Structured detailed target-first report across the complete official schema. */
  public TargetMappingPlanReport targetPlanDetailedReport(MappingPlan plan) {
    return TargetMappingPlanReport.from(compile(plan), Optional.empty(), Detail.DETAILED);
  }

  /** Target-first compact view across the complete official schema. */
  public String targetPlan(MappingPlan plan) {
    return TargetMappingPlanRenderer.render(targetPlanReport(plan));
  }

  /** Target-first detailed view across the complete official schema. */
  public String targetPlanDetailed(MappingPlan plan) {
    return TargetMappingPlanRenderer.render(targetPlanDetailedReport(plan));
  }

  /** Structured compact target-first report pruned to one datapackage.json. */
  public TargetMappingPlanReport targetPlanReport(MappingPlan plan, DataPackage dataPackage) {
    MappingDatasetScope scope = MappingDatasetScope.from(dataPackage, plan.computedResources());
    return TargetMappingPlanReport.from(
        compile(plan, dataPackage), Optional.of(scope), Detail.COMPACT);
  }

  /** Structured detailed target-first report pruned to one datapackage.json. */
  public TargetMappingPlanReport targetPlanDetailedReport(
      MappingPlan plan, DataPackage dataPackage) {
    MappingDatasetScope scope = MappingDatasetScope.from(dataPackage, plan.computedResources());
    return TargetMappingPlanReport.from(
        compile(plan, dataPackage), Optional.of(scope), Detail.DETAILED);
  }

  /** Target-first compact view pruned to resources and fields declared by one datapackage.json. */
  public String targetPlan(MappingPlan plan, DataPackage dataPackage) {
    return TargetMappingPlanRenderer.render(targetPlanReport(plan, dataPackage));
  }

  /** Target-first detailed view pruned to resources and fields declared by one datapackage.json. */
  public String targetPlanDetailed(MappingPlan plan, DataPackage dataPackage) {
    return TargetMappingPlanRenderer.render(targetPlanDetailedReport(plan, dataPackage));
  }

  /** Physical resources and columns required by the compiled canonical plan. */
  public MappingInputRequirements inputRequirements(MappingPlan plan) {
    return inputRequirements(plan, compile(plan), null);
  }

  /** Physical resources and columns required after pruning the canonical plan to one dataset. */
  public MappingInputRequirements inputRequirements(MappingPlan plan, DataPackage dataPackage) {
    MappingDatasetScope scope = MappingDatasetScope.from(dataPackage, plan.computedResources());
    return inputRequirements(
        plan, new CompiledMappingDatasetPruner().prune(compile(plan), scope), scope);
  }

  public Dataset<ExtendedRecord> execute(TableLoader loader, MappingPlan plan) {
    return executeCompiled(loader, plan, compile(plan), null, false).records();
  }

  /** Executes the canonical mapping after pruning it to one datapackage.json. */
  public Dataset<ExtendedRecord> execute(
      TableLoader loader, MappingPlan plan, DataPackage dataPackage) {
    MappingDatasetScope scope = MappingDatasetScope.from(dataPackage, plan.computedResources());
    CompiledMapping compiled = new CompiledMappingDatasetPruner().prune(compile(plan), scope);
    return executeCompiled(loader, plan, compiled, scope, false).records();
  }

  /**
   * Executes the mapping and exposes the relation-branch diagnostics already gathered by the Spark
   * path executor.
   */
  public MappingExecutionOutput executeWithMetrics(TableLoader loader, MappingPlan plan) {
    return executeCompiled(loader, plan, compile(plan), null, true);
  }

  /** Executes the dataset-pruned canonical mapping and exposes its relation-branch diagnostics. */
  public MappingExecutionOutput executeWithMetrics(
      TableLoader loader, MappingPlan plan, DataPackage dataPackage) {
    MappingDatasetScope scope = MappingDatasetScope.from(dataPackage, plan.computedResources());
    CompiledMapping compiled = new CompiledMappingDatasetPruner().prune(compile(plan), scope);
    return executeCompiled(loader, plan, compiled, scope, true);
  }

  private MappingInputRequirements inputRequirements(
      MappingPlan plan, CompiledMapping compiled, MappingDatasetScope datasetScope) {
    SchemaGraph graph = plan.schemaGraph(schemaGraph);
    MappingInputRequirementsAnalyzer analyzer =
        datasetScope == null
            ? new MappingInputRequirementsAnalyzer(graph)
            : new MappingInputRequirementsAnalyzer(graph, datasetScope);
    return analyzer.analyze(compiled, plan.computedResources());
  }

  private MappingExecutionOutput executeCompiled(
      TableLoader loader,
      MappingPlan plan,
      CompiledMapping compiled,
      MappingDatasetScope datasetScope,
      boolean sharePathPrefixes) {
    Objects.requireNonNull(loader, "loader");
    MappingInputRequirements requirements = inputRequirements(plan, compiled, datasetScope);
    TableLoader projected = ProjectedTableLoader.wrap(loader, requirements);
    TableLoader input =
        ComputedResource.loadRequested(
            projected, plan.computedResources(), requirements::usesResource);

    ExecutionMetricsCollector collector = new ExecutionMetricsCollector();
    org.gbif.pipelines.spark.dwcdp.mapping.execution.SparkPathPrefixCache prefixCache =
        sharePathPrefixes
            ? org.gbif.pipelines.spark.dwcdp.mapping.execution.SparkPathPrefixCache.enabled()
            : org.gbif.pipelines.spark.dwcdp.mapping.execution.SparkPathPrefixCache.disabled();
    SparkExtendedRecordExecutor executor =
        new SparkExtendedRecordExecutor(plan.schemaGraph(schemaGraph), collector, prefixCache);
    Dataset<ExtendedRecord> records = executor.execute(input, compiled);
    return new MappingExecutionOutput(records, collector.snapshot(), prefixCache::close);
  }
}
