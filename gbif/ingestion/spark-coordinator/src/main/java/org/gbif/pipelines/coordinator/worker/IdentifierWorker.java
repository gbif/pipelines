package org.gbif.pipelines.coordinator.worker;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;
import org.gbif.common.messaging.api.messages.PipelinesVerbatimMessage;
import org.gbif.orchestrator.api.json.OrchestratorJson;
import org.gbif.orchestrator.api.report.ReportTypes;
import org.gbif.orchestrator.api.step.Report;
import org.gbif.pipelines.coordinator.IdentifierValidationResult;
import org.gbif.pipelines.coordinator.PostprocessValidation;

/**
 * Validates the identifiers of verbatim records; see {@link IdentifierStandaloneRunner} and {@link
 * IdentifierDistributedRunner}. The check result is reported as {@code IDENTIFIERS}; the
 * orchestrator decides whether bad identifiers stop the workflow, so the step does not fail on
 * them.
 */
@Slf4j
public class IdentifierWorker implements StepWorker<PipelinesVerbatimMessage> {

  @Override
  public Class<PipelinesVerbatimMessage> messageClass() {
    return PipelinesVerbatimMessage.class;
  }

  @Override
  public StepResult result(PipelinesVerbatimMessage message, WorkerContext context)
      throws Exception {
    IdentifierValidationResult result =
        PostprocessValidation.builder()
            .message(message)
            .fileSystem(context.fileSystem())
            .config(context.config().getStandalone())
            .outputPath(context.config().getOutputPath())
            // Validations use ephemeral keys that are not registered datasets.
            .bypassRegistry(true)
            .build()
            .validate();
    log.info("Identifier validation: {}", result);
    JsonNode content = OrchestratorJson.mapper().valueToTree(result);
    return new StepResult(Map.of(), List.of(new Report(ReportTypes.IDENTIFIERS, content, null)));
  }
}
