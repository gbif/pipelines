package org.gbif.pipelines.coordinator.worker;

import static org.gbif.pipelines.spark.ArgsConstants.OCCURRENCE_ID_VALID_ARG;
import static org.gbif.pipelines.spark.ArgsConstants.TRIPLET_VALID_ARG;

import java.util.List;
import org.gbif.api.model.pipelines.StepType;
import org.gbif.common.messaging.api.messages.PipelinesVerbatimMessage;
import org.gbif.pipelines.util.DistributedUtil;

/**
 * Interprets occurrence records on the cluster: the job runs as the Airflow DAG configured as
 * {@code airflowConfig.validatorInterpretationDag}, not in this process.
 */
public class OccurrenceInterpretationDistributedRunner
    implements StepRunner<PipelinesVerbatimMessage> {

  @Override
  public void run(PipelinesVerbatimMessage message, WorkerContext context) throws Exception {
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
        "validator-interpretation",
        context.config().getAirflowConfig().validatorInterpretationDag,
        // Only names the Spark application.
        StepType.VALIDATOR_VERBATIM_TO_INTERPRETED,
        recordsNumber,
        List.of(
            TRIPLET_VALID_ARG + "=" + message.getValidationResult().isTripletValid(),
            OCCURRENCE_ID_VALID_ARG + "=" + message.getValidationResult().isOccurrenceIdValid()));
  }
}
