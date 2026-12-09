package org.gbif.pipelines.coordinator.worker;

import org.gbif.common.messaging.api.messages.DwcDpStageMessage;

/**
 * Copies a DwC-DP data package into staged tables; see {@link DwcDpStageStandaloneRunner}. Fast
 * enough to always run standalone.
 */
public class DwcDpStageWorker implements StepWorker<DwcDpStageMessage> {

  @Override
  public Class<DwcDpStageMessage> messageClass() {
    return DwcDpStageMessage.class;
  }
}
