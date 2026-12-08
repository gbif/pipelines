package org.gbif.pipelines.tasks.validators.validator;

import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import lombok.AllArgsConstructor;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.gbif.api.model.pipelines.StepType;
import org.gbif.common.messaging.AbstractMessageCallback;
import org.gbif.common.messaging.api.MessagePublisher;
import org.gbif.common.messaging.api.messages.PipelineBasedMessage;
import org.gbif.common.messaging.api.messages.PipelinesArchiveValidatorMessage;
import org.gbif.dwca.validation.xml.SchemaValidatorFactory;
import org.gbif.orchestrator.api.report.ReportTypes;
import org.gbif.orchestrator.api.step.StepCompleted;
import org.gbif.orchestrator.api.step.StepHeader;
import org.gbif.orchestrator.client.OrchestratorReplies;
import org.gbif.pipelines.common.configs.OrchestratorConfiguration;
import org.gbif.pipelines.tasks.PipelinesCallback;
import org.gbif.pipelines.tasks.StepHandler;
import org.gbif.pipelines.tasks.ValidatorCallback;
import org.gbif.pipelines.tasks.validators.validator.validate.ArchiveValidatorFactory;
import org.gbif.pipelines.tasks.validators.validator.validate.OrchestratedArchiveValidation;
import org.gbif.registry.ws.client.pipelines.PipelinesHistoryClient;
import org.gbif.validator.api.Validation;
import org.gbif.validator.ws.client.ValidationWsClient;

/** Callback that is called when the {@link PipelinesArchiveValidatorMessage} is received. */
@Slf4j
@AllArgsConstructor
public class ArchiveValidatorCallback
    extends AbstractMessageCallback<PipelinesArchiveValidatorMessage>
    implements StepHandler<PipelinesArchiveValidatorMessage, PipelineBasedMessage> {

  private final ArchiveValidatorConfiguration config;
  private final MessagePublisher publisher;
  private final PipelinesHistoryClient historyClient;
  private final ValidationWsClient validationClient;
  private final SchemaValidatorFactory schemaValidatorFactory;

  @Override
  public void handleMessage(PipelinesArchiveValidatorMessage message) {
    Optional<StepHeader> header = OrchestratorReplies.header(message);
    if (header.isPresent()) {
      handleForOrchestrator(message, header.get());
      return;
    }

    if (config.validatorOnly) {
      ValidatorCallback.<PipelinesArchiveValidatorMessage, PipelineBasedMessage>builder()
          .validationClient(validationClient)
          .config(config)
          .stepType(StepType.VALIDATOR_VALIDATE_ARCHIVE)
          .publisher(publisher)
          .message(message)
          .handler(this)
          .build()
          .handleMessage();
    } else {
      // TODO: never used?
      PipelinesCallback.<PipelinesArchiveValidatorMessage, PipelineBasedMessage>builder()
          .historyClient(historyClient)
          .config(config)
          .stepType(StepType.VALIDATOR_VALIDATE_ARCHIVE)
          .publisher(publisher)
          .message(message)
          .handler(this)
          .build()
          .handleMessage();
    }
  }

  /**
   * Orchestrator mode: checks the archive without validator-ws, then replies with the {@code
   * ARCHIVE_VALIDATION} report and the outputs later steps need. An invalid archive is a successful
   * step whose report the orchestrator rejects; an error (or an unsupported format) fails the step.
   * No next message: the orchestrator dispatches.
   */
  void handleForOrchestrator(PipelinesArchiveValidatorMessage message, StepHeader header) {
    Instant started = Instant.now();
    StepCompleted completed;
    try {
      if (!isMessageCorrect(message)) {
        throw new IllegalArgumentException("No file format or validation key in " + message);
      }
      OrchestratedArchiveValidation result =
          ArchiveValidatorFactory.builder()
              .config(config)
              .message(message)
              .schemaValidatorFactory(schemaValidatorFactory)
              .build()
              .create()
              .validateForOrchestrator();
      log.info(
          "Archive of validation {} checked: valid={}", message.getDatasetUuid(), result.valid());
      completed =
          OrchestratorReplies.succeeded(
              header,
              started,
              result.outputs(),
              List.of(OrchestratorReplies.report(ReportTypes.ARCHIVE_VALIDATION, result.report())));
    } catch (Exception e) {
      log.error("Archive validation of {} failed", message.getDatasetUuid(), e);
      completed = OrchestratorReplies.failed(header, started, e);
    }
    try {
      OrchestratorConfiguration orchestrator = config.stepConfig.orchestrator;
      new OrchestratorReplies(publisher, orchestrator.exchange, orchestrator.completionRoutingKey)
          .send(completed);
    } catch (Exception e) {
      // The step stays dispatched until the orchestrator's timeout handling.
      log.error("Could not reply to the orchestrator for {}", header, e);
    }
  }

  @Override
  public String getRouting() {
    PipelinesArchiveValidatorMessage message = new PipelinesArchiveValidatorMessage();
    if (config.validatorOnly) {
      message.setPipelineSteps(Collections.singleton(StepType.VALIDATOR_VALIDATE_ARCHIVE.name()));
    }
    return message.getRoutingKey();
  }

  @Override
  public boolean isMessageCorrect(PipelinesArchiveValidatorMessage message) {
    return message.getFileFormat() != null && message.getDatasetUuid() != null;
  }

  @Override
  public Runnable createRunnable(PipelinesArchiveValidatorMessage message) {
    return () -> {
      log.info("Running validation for {}", message.getDatasetUuid());
      ArchiveValidatorFactory.builder()
          .validationClient(validationClient)
          .config(config)
          .message(message)
          .schemaValidatorFactory(schemaValidatorFactory)
          .build()
          .create()
          .validate();
    };
  }

  @SneakyThrows
  @Override
  public PipelineBasedMessage createOutgoingMessage(PipelinesArchiveValidatorMessage message) {
    return ArchiveValidatorFactory.builder()
        .message(message)
        .config(config)
        .build()
        .create()
        .createOutgoingMessage();
  }

  @Override
  public Validation.Status getFinalValidationStatus(PipelinesArchiveValidatorMessage message) {
    return ArchiveValidatorFactory.builder()
        .message(message)
        .config(config)
        .build()
        .create()
        .getFinalValidationStatus();
  }
}
