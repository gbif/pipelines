package org.gbif.pipelines.coordinator;

import lombok.extern.slf4j.Slf4j;
import org.gbif.common.messaging.api.MessagePublisher;
import org.gbif.common.messaging.api.messages.DwcDpStageMessage;
import org.gbif.orchestrator.api.step.StepType;
import org.gbif.pipelines.common.PipelinesVariables;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.spark.DataPackageConversionPipeline;

@Slf4j
public class ValidatorDwcDpStageCallback extends OrchestratedValidatorCallback<DwcDpStageMessage>
    implements CloseableMessageCallback<DwcDpStageMessage> {

  public ValidatorDwcDpStageCallback(
      PipelinesConfig config, MessagePublisher publisher, String master) {
    super(config, publisher, master);
  }

  @Override
  protected StepType orchestratorStep() {
    return StepType.VALIDATOR_DWCDP_STAGE;
  }

  @Override
  protected void runPipeline(DwcDpStageMessage message) throws Exception {
    String datasetId = message.getDatasetUuid().toString();
    int attempt = message.getAttempt();

    DataPackageConversionPipeline.runCopy(
        new DataPackageConversionPipeline.CopyConfig(
            sparkSession,
            pipelinesConfig.getDwcdpNfsRepository(),
            pipelinesConfig.getOutputPath(),
            datasetId,
            attempt,
            pipelinesConfig.getPartitionSizeInMB() * 1024L * 1024L));
  }

  @Override
  protected String getMetaFileName() {
    return PipelinesVariables.Pipeline.DWCDP_STAGE + ".yml";
  }

  @Override
  public Class<DwcDpStageMessage> getMessageClass() {
    return DwcDpStageMessage.class;
  }
}
