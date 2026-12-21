package org.gbif.pipelines.coordinator.worker;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.InputStream;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.fs.Path;
import org.gbif.common.messaging.api.messages.PipelinesInterpretedMessage;
import org.gbif.orchestrator.api.json.OrchestratorJson;
import org.gbif.orchestrator.api.report.ReportTypes;
import org.gbif.orchestrator.api.step.Report;
import org.gbif.pipelines.spark.ValidatorMetricsPipeline;

/**
 * Collects the validation metrics of interpreted records; see {@link
 * ValidatorMetricsStandaloneRunner} and {@link ValidatorMetricsDistributedRunner}. The metrics the
 * job wrote are reported as {@code INTERPRETATION_METRICS}.
 */
public class ValidatorMetricsWorker implements StepWorker<PipelinesInterpretedMessage> {

  @Override
  public Class<PipelinesInterpretedMessage> messageClass() {
    return PipelinesInterpretedMessage.class;
  }

  @Override
  public StepResult result(PipelinesInterpretedMessage message, WorkerContext context)
      throws Exception {
    Path path =
        new Path(
            // {OUTPUT_PATH}/{UUID}/{ATTEMPT}/{METRIC_FILE_NAME}
            String.format(
                "%s/%s/%d/%s",
                context.config().getOutputPath(),
                message.getDatasetUuid(),
                message.getAttempt(),
                ValidatorMetricsPipeline.METRICS_FILENAME));
    JsonNode metrics;
    try (InputStream in = context.fileSystem().open(path)) {
      metrics = OrchestratorJson.mapper().readTree(in);
    }
    return new StepResult(
        Map.of(), List.of(new Report(ReportTypes.INTERPRETATION_METRICS, metrics, null)));
  }
}
