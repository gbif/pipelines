package org.gbif.pipelines.coordinator.worker;

import org.gbif.common.messaging.api.messages.PipelinesVerbatimMessage;

/**
 * Interprets verbatim occurrence records; see {@link OccurrenceInterpretationStandaloneRunner} and
 * {@link OccurrenceInterpretationDistributedRunner}.
 */
public class OccurrenceInterpretationWorker implements StepWorker<PipelinesVerbatimMessage> {

  @Override
  public Class<PipelinesVerbatimMessage> messageClass() {
    return PipelinesVerbatimMessage.class;
  }
}
