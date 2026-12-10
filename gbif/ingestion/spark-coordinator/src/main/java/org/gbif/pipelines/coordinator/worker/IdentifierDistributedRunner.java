package org.gbif.pipelines.coordinator.worker;

import static org.gbif.pipelines.spark.ArgsConstants.OCCURRENCE_ID_VALID_ARG;
import static org.gbif.pipelines.spark.ArgsConstants.TRIPLET_VALID_ARG;
import static org.gbif.pipelines.spark.ArgsConstants.USE_EXTENDED_RECORD_ID_ARG;

import java.util.List;
import org.gbif.api.model.pipelines.StepType;
import org.gbif.common.messaging.api.messages.PipelinesVerbatimMessage;
import org.gbif.pipelines.util.DistributedUtil;

/**
 * Validates identifiers on the cluster: the job runs as the Airflow DAG configured as {@code
 * airflowConfig.validatorIdentifiersDag}, not in this process.
 */
public class IdentifierDistributedRunner implements StepRunner<PipelinesVerbatimMessage> {

  @Override
  public void run(PipelinesVerbatimMessage message, WorkerContext context) throws Exception {
    DistributedUtil.runPipeline(
        context.config(),
        message,
        "validator-identifiers",
        context.fileSystem(),
        context.config().getAirflowConfig().validatorIdentifiersDag,
        // Only names the Spark application.
        StepType.VALIDATOR_VERBATIM_TO_IDENTIFIER,
        List.of(
            TRIPLET_VALID_ARG + "=" + message.getValidationResult().isTripletValid(),
            OCCURRENCE_ID_VALID_ARG + "=" + message.getValidationResult().isOccurrenceIdValid(),
            USE_EXTENDED_RECORD_ID_ARG
                + "="
                + Boolean.TRUE.equals(message.getValidationResult().getUseExtendedRecordId())));
  }
}
