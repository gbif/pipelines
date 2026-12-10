package org.gbif.pipelines.coordinator.worker;

import java.util.List;
import org.gbif.api.model.pipelines.StepType;
import org.gbif.common.messaging.api.messages.PipelinesInterpretedMessage;
import org.gbif.pipelines.util.DistributedUtil;

/**
 * Collects validation metrics on the cluster: the job runs as the Airflow DAG configured as {@code
 * airflowConfig.validatorMetricsDag}, not in this process.
 */
public class ValidatorMetricsDistributedRunner implements StepRunner<PipelinesInterpretedMessage> {

  @Override
  public void run(PipelinesInterpretedMessage message, WorkerContext context) throws Exception {
    Long numberOfRecords =
        message.getValidationResult() == null
            ? null
            : message.getValidationResult().getNumberOfRecords();
    long recordsNumber =
        numberOfRecords != null
            ? numberOfRecords
            : DistributedUtil.getRecordsNumber(context.config(), message, context.fileSystem());
    DistributedUtil.runSparkDag(
        context.config(),
        message,
        "validator-metrics",
        context.config().getAirflowConfig().validatorMetricsDag,
        // Only names the Spark application.
        StepType.VALIDATOR_COLLECT_METRICS,
        recordsNumber,
        List.of());
  }
}
