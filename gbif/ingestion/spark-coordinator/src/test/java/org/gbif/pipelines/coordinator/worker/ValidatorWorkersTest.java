package org.gbif.pipelines.coordinator.worker;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.gbif.common.messaging.api.messages.PipelinesInterpretedMessage;
import org.gbif.common.messaging.api.messages.PipelinesVerbatimMessage;
import org.gbif.orchestrator.api.report.ReportTypes;
import org.gbif.pipelines.common.PipelinesVariables.Metrics;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.core.utils.MetricsUtil;
import org.gbif.pipelines.spark.IdentifiersPipeline;
import org.gbif.pipelines.spark.ValidatorMetricsPipeline;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The validator workers report what their jobs wrote. */
class ValidatorWorkersTest {

  private static final int ATTEMPT = 3;

  @Test
  void identifiersAreReportedNotFailedOnDuplicates(@TempDir Path tempDir) throws Exception {
    UUID dataset = UUID.randomUUID();
    try (FileSystem fs = FileSystem.getLocal(new Configuration())) {
      MetricsUtil.writeMetricsYaml(
          fs,
          Map.of(
              Metrics.GBIF_ID_RECORDS_COUNT + Metrics.ATTEMPTED, 10L,
              Metrics.ABSENT_GBIF_ID_COUNT + Metrics.ATTEMPTED, 0L,
              Metrics.UNIQUE_IDS_COUNT + Metrics.ATTEMPTED, 9L,
              Metrics.DUPLICATE_IDS_COUNT + Metrics.ATTEMPTED, 1L),
          attemptDir(tempDir, dataset) + "/" + IdentifiersPipeline.METRICS_FILENAME);

      PipelinesVerbatimMessage message =
          new PipelinesVerbatimMessage(
              dataset, ATTEMPT, Set.of(), Set.of(), null, null, null, null, null, null, null);

      StepResult result =
          new IdentifierWorker().result(message, new WorkerContext(config(tempDir), fs));

      assertTrue(result.outputs().isEmpty());
      assertEquals(1, result.reports().size());
      assertEquals(ReportTypes.IDENTIFIERS, result.reports().get(0).type());
      JsonNode content = result.reports().get(0).content();
      assertEquals(10, content.path("totalRecords").asLong());
      assertEquals(1, content.path("duplicateIdentifiers").asLong());
    }
  }

  @Test
  void metricsAreReportedFromTheJobsFile(@TempDir Path tempDir) throws Exception {
    UUID dataset = UUID.randomUUID();
    try (FileSystem fs = FileSystem.getLocal(new Configuration())) {
      String path = attemptDir(tempDir, dataset) + "/" + ValidatorMetricsPipeline.METRICS_FILENAME;
      try (OutputStream out = fs.create(new org.apache.hadoop.fs.Path(path))) {
        out.write("{\"indexeable\":true,\"fileInfos\":[]}".getBytes(StandardCharsets.UTF_8));
      }

      PipelinesInterpretedMessage message = new PipelinesInterpretedMessage();
      message.setDatasetUuid(dataset);
      message.setAttempt(ATTEMPT);

      StepResult result =
          new ValidatorMetricsWorker().result(message, new WorkerContext(config(tempDir), fs));

      assertEquals(1, result.reports().size());
      assertEquals(ReportTypes.INTERPRETATION_METRICS, result.reports().get(0).type());
      assertTrue(result.reports().get(0).content().path("indexeable").asBoolean());
    }
  }

  private static String attemptDir(Path tempDir, UUID dataset) {
    return "file://" + tempDir + "/" + dataset + "/" + ATTEMPT;
  }

  private static PipelinesConfig config(Path tempDir) {
    PipelinesConfig config = new PipelinesConfig();
    config.setOutputPath("file://" + tempDir);
    config.setInputPath("file://" + tempDir);
    return config;
  }
}
