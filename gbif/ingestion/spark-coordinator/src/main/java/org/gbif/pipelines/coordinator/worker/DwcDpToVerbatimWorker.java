package org.gbif.pipelines.coordinator.worker;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.gbif.api.vocabulary.DatasetType;
import org.gbif.common.messaging.api.messages.DwcDpToVerbatimMessage;
import org.gbif.orchestrator.api.json.OrchestratorJson;
import org.gbif.orchestrator.api.report.ReportTypes;
import org.gbif.orchestrator.api.step.OutputKeys;
import org.gbif.orchestrator.api.step.Report;
import org.gbif.orchestrator.api.step.StepType;
import org.gbif.pipelines.common.PipelinesException;
import org.gbif.pipelines.common.PipelinesVariables.Metrics;
import org.gbif.pipelines.common.PipelinesVariables.Pipeline;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.core.utils.MetricsUtil;
import org.gbif.pipelines.spark.DwcDpToVerbatimPipeline;
import org.gbif.pipelines.spark.dwcdp.DwcDpVerbatimConverter;
import org.gbif.pipelines.spark.util.PathUtil;

/** Converts staged DwC-DP data to verbatim records, in this process. */
@Slf4j
public class DwcDpToVerbatimWorker implements StepWorker<DwcDpToVerbatimMessage> {

  private static final ObjectMapper JSON = OrchestratorJson.mapper();

  @Override
  public StepType stepType() {
    return StepType.VALIDATOR_DWCDP_TO_VERBATIM;
  }

  @Override
  public Class<DwcDpToVerbatimMessage> messageClass() {
    return DwcDpToVerbatimMessage.class;
  }

  /**
   * The data shape comes from the staged tables, not from message flags: a table with rows is
   * converted. The flags are set on the message because both the standalone and the distributed run
   * read them from there.
   */
  @Override
  public void prepare(DwcDpToVerbatimMessage message, WorkerContext context) {
    String stagePath =
        PathUtil.interpretedAttemptPath(
                context.config().getOutputPath(),
                message.getDatasetUuid().toString(),
                message.getAttempt())
            + "/"
            + Pipeline.DWCDP_STAGE
            + ".yml";
    Map<String, Long> counts = MetricsUtil.readMetricsYaml(context.fileSystem(), stagePath);
    message.setContainsEvents(counts.getOrDefault("COUNT_EVENT", 0L) > 0);
    message.setContainsOccurrences(counts.getOrDefault("COUNT_OCCURRENCE", 0L) > 0);
    log.info(
        "Staged data of {} attempt {}: events={}, occurrences={}",
        message.getDatasetUuid(),
        message.getAttempt(),
        message.isContainsEvents(),
        message.isContainsOccurrences());
  }

  @Override
  public void run(DwcDpToVerbatimMessage message, WorkerContext context) throws Exception {
    DwcDpToVerbatimPipeline.run(
        context.sparkSession(),
        context.fileSystem(),
        context.config(),
        message.getDatasetUuid().toString(),
        message.getAttempt(),
        message.isContainsEvents(),
        message.isContainsOccurrences());
  }

  /** What the conversion produced, for the next requests, and the conversion report. */
  @Override
  public StepResult result(DwcDpToVerbatimMessage message, WorkerContext context) {
    String datasetId = message.getDatasetUuid().toString();
    int attempt = message.getAttempt();
    long occurrenceCount = readMetric(context, datasetId, attempt, Metrics.ARCHIVE_TO_OCC_COUNT);
    long eventCount = readMetric(context, datasetId, attempt, Metrics.EVENT_CORE_RECORDS_COUNT);
    DatasetType datasetType =
        message.isContainsEvents() ? DatasetType.SAMPLING_EVENT : DatasetType.OCCURRENCE;
    Map<String, String> outputs =
        Map.of(
            OutputKeys.DATASET_TYPE, datasetType.name(),
            OutputKeys.OCCURRENCE_RECORDS, Long.toString(occurrenceCount),
            OutputKeys.EVENT_RECORDS, Long.toString(eventCount));
    return new StepResult(outputs, conversionReport(context, datasetId, attempt));
  }

  /**
   * The compact plan and the statistics, as {@code {"compact": ..., "statistics": ...}}. The
   * detailed plan can be large and stays in HDFS. Missing files are left out.
   */
  private static List<Report> conversionReport(
      WorkerContext context, String datasetId, int attempt) {
    String base =
        PathUtil.interpretedAttemptPath(context.config().getInputPath(), datasetId, attempt) + "/";
    ObjectNode content = JSON.createObjectNode();
    readJson(context.fileSystem(), base + DwcDpVerbatimConverter.INGEST_PLAN_COMPACT_JSON)
        .ifPresent(json -> content.set("compact", json));
    readJson(context.fileSystem(), base + DwcDpVerbatimConverter.STATISTICS_REPORT_JSON)
        .ifPresent(json -> content.set("statistics", json));
    return content.isEmpty()
        ? List.of()
        : List.of(new Report(ReportTypes.DWCDP_CONVERSION, content, null));
  }

  private static Optional<JsonNode> readJson(FileSystem fileSystem, String path) {
    try (InputStream in = fileSystem.open(new Path(path))) {
      return Optional.of(JSON.readTree(in));
    } catch (IOException e) {
      log.warn("Conversion report {} not readable: {}", path, e.getMessage());
      return Optional.empty();
    }
  }

  private static long readMetric(WorkerContext context, String datasetId, int attempt, String key) {
    PipelinesConfig config = context.config();
    String metricsPath =
        PathUtil.interpretedAttemptPath(config.getOutputPath(), datasetId, attempt)
            + "/"
            + Pipeline.ARCHIVE_TO_VERBATIM
            + ".yml";
    try {
      Map<String, Long> metrics = MetricsUtil.readMetricsYaml(context.fileSystem(), metricsPath);
      return metrics.getOrDefault(key, 0L);
    } catch (PipelinesException e) {
      log.warn("Metric {} not found in {} — defaulting to 0", key, metricsPath);
      return 0L;
    }
  }
}
