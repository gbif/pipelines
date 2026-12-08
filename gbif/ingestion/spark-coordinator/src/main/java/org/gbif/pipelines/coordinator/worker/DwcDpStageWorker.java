package org.gbif.pipelines.coordinator.worker;

import org.gbif.common.messaging.api.messages.DwcDpStageMessage;
import org.gbif.orchestrator.api.step.StepType;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.spark.DataPackageConversionPipeline;

/** Copies a DwC-DP data package into staged tables. Fast enough to always run standalone. */
public class DwcDpStageWorker implements StepWorker<DwcDpStageMessage> {

  @Override
  public StepType stepType() {
    return StepType.VALIDATOR_DWCDP_STAGE;
  }

  @Override
  public Class<DwcDpStageMessage> messageClass() {
    return DwcDpStageMessage.class;
  }

  @Override
  public void run(DwcDpStageMessage message, WorkerContext context) throws Exception {
    PipelinesConfig config = context.config();
    DataPackageConversionPipeline.runCopy(
        new DataPackageConversionPipeline.CopyConfig(
            context.sparkSession(),
            config.getDwcdpNfsRepository(),
            config.getOutputPath(),
            message.getDatasetUuid().toString(),
            message.getAttempt(),
            config.getPartitionSizeInMB() * 1024L * 1024L));
  }
}
