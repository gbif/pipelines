package org.gbif.pipelines.tasks.validators.validator.validate;

import java.util.Optional;
import lombok.Builder;
import org.gbif.api.vocabulary.DatasetType;
import org.gbif.common.messaging.api.messages.PipelinesArchiveValidatorMessage;
import org.gbif.dwca.validation.xml.SchemaValidatorFactory;
import org.gbif.orchestrator.client.OrchestratorReplies;
import org.gbif.pipelines.common.configs.ChecklistBankConfiguration;
import org.gbif.pipelines.tasks.validators.validator.ArchiveValidatorConfiguration;
import org.gbif.pipelines.validator.checklist.ChecklistValidator;
import org.gbif.validator.api.FileFormat;
import org.gbif.validator.ws.client.ValidationWsClient;

@Builder
public class ArchiveValidatorFactory {

  private final ArchiveValidatorConfiguration config;
  private final ValidationWsClient validationClient;
  private final SchemaValidatorFactory schemaValidatorFactory;
  private final PipelinesArchiveValidatorMessage message;

  public ArchiveValidator create() {

    Optional<DatasetType> datasetTypeOpt =
        DatasetTypeUtils.getDatasetType(config.archiveRepository, message.getDatasetUuid());

    if (datasetTypeOpt.isPresent()
        && datasetTypeOpt.get() == DatasetType.CHECKLIST
        && FileFormat.DWCA.name().equals(message.getFileFormat())) {
      return ChecklistDwcaArchiveValidator.builder()
          .validationClient(validationClient)
          .config(config)
          .message(message)
          .schemaValidatorFactory(schemaValidatorFactory)
          .checklistValidator(checklistValidator())
          .build();
    }

    // DWCA
    if (FileFormat.DWCA.name().equals(message.getFileFormat())) {
      return DwcaArchiveValidator.builder()
          .validationClient(validationClient)
          .config(config)
          .message(message)
          .schemaValidatorFactory(schemaValidatorFactory)
          .build();
    }

    // COLDP
    if (FileFormat.COLDP.name().equals(message.getFileFormat())) {
      return ColDPArchiveValidator.builder()
          .validationClient(validationClient)
          .config(config)
          .message(message)
          .checklistValidator(checklistValidator())
          .build();
    }

    // XML
    if (FileFormat.XML.name().equals(message.getFileFormat())) {
      return XmlArchiveValidator.builder()
          .validationClient(validationClient)
          .config(config)
          .message(message)
          .build();
    }

    // Tabular or spreadsheet
    if (FileFormat.TABULAR.name().equals(message.getFileFormat())
        || FileFormat.SPREADSHEET.name().equals(message.getFileFormat())) {
      return SingleFileArchiveValidator.builder()
          .validationClient(validationClient)
          .config(config)
          .message(message)
          .build();
    }

    // Default
    return DefaultValidator.builder().validationClient(validationClient).message(message).build();
  }

  private ChecklistValidator checklistValidator() {
    return new ChecklistValidator(
        config.stepConfig.registry.wsUrl,
        config.clbConfig.url,
        config.clbConfig.user,
        config.clbConfig.password,
        clbCallbackUrl(),
        config.clbConfig.callbackSecret);
  }

  /**
   * Where ChecklistBank calls back: validator-ws for a legacy validation, flow-orchestrator-ws for
   * one the orchestrator dispatched (its message carries the step header), so both can run at the
   * same time. Both URLs are signed with the same secret.
   */
  String clbCallbackUrl() {
    ChecklistBankConfiguration clb = config.clbConfig;
    boolean orchestrated = OrchestratorReplies.header(message).isPresent();
    if (orchestrated
        && clb.orchestratorCallbackUrl != null
        && !clb.orchestratorCallbackUrl.isBlank()) {
      return clb.orchestratorCallbackUrl;
    }
    return clb.callbackUrl;
  }
}
