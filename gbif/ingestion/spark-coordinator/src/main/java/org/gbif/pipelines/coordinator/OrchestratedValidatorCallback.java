package org.gbif.pipelines.coordinator;

import org.gbif.common.messaging.api.MessagePublisher;
import org.gbif.common.messaging.api.messages.PipelineBasedMessage;
import org.gbif.orchestrator.api.step.StepType;
import org.gbif.pipelines.core.config.model.PipelinesConfig;

/**
 * A validator step that only the flow-orchestrator runs, such as the DwC-DP steps, which
 * validator-ws never had. It is named by the orchestrator's {@link StepType}, not gbif-api's, and
 * has no validator-ws path: no status updates and no next message. A message without a step header
 * is ignored.
 */
public abstract class OrchestratedValidatorCallback<I extends PipelineBasedMessage>
    extends ValidatorCallback<I, PipelineBasedMessage> {

  protected OrchestratedValidatorCallback(
      PipelinesConfig pipelinesConfig, MessagePublisher publisher, String sparkMaster) {
    super(pipelinesConfig, publisher, sparkMaster);
  }

  /** The orchestrator step this callback runs. */
  protected abstract StepType orchestratorStep();

  @Override
  protected final String stepName() {
    return orchestratorStep().name();
  }

  @Override
  protected final boolean orchestratedOnly() {
    return true;
  }

  /** Not used: the step has no validator-ws path. */
  @Override
  protected final org.gbif.api.model.pipelines.StepType getStepType() {
    throw new UnsupportedOperationException(
        stepName() + " only runs for the flow-orchestrator and has no gbif-api step type");
  }

  /** Not used: the orchestrator dispatches the next step. */
  @Override
  public final PipelineBasedMessage createOutgoingMessage(I message) {
    throw new UnsupportedOperationException(
        stepName() + " only runs for the flow-orchestrator, which dispatches the next step");
  }
}
