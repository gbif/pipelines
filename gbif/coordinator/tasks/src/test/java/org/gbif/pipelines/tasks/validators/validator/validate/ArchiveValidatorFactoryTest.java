package org.gbif.pipelines.tasks.validators.validator.validate;

import static org.junit.Assert.assertEquals;

import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.gbif.common.messaging.api.messages.PipelinesArchiveValidatorMessage;
import org.gbif.orchestrator.api.json.OrchestratorJson;
import org.gbif.orchestrator.api.step.StepHeader;
import org.gbif.orchestrator.api.step.StepType;
import org.gbif.pipelines.common.configs.ChecklistBankConfiguration;
import org.gbif.pipelines.tasks.validators.validator.ArchiveValidatorConfiguration;
import org.junit.Test;

/** ChecklistBank calls back the web service that owns the validation. */
public class ArchiveValidatorFactoryTest {

  private static final UUID KEY = UUID.fromString("673f2308-3501-474f-85d5-a832825bb46c");
  private static final String LEGACY_URL = "https://validator-ws/validation/clbValidationCallback";
  private static final String ORCHESTRATOR_URL =
      "https://flow-orchestrator-ws/validation/clbValidationCallback";

  @Test
  public void legacyValidationsCallBackValidatorWs() {
    assertEquals(LEGACY_URL, callbackUrl(config(ORCHESTRATOR_URL), message(false)));
  }

  @Test
  public void orchestratedValidationsCallBackTheOrchestrator() {
    assertEquals(ORCHESTRATOR_URL, callbackUrl(config(ORCHESTRATOR_URL), message(true)));
  }

  @Test
  public void withoutTheOrchestratorUrlEveryValidationUsesTheLegacyOne() {
    assertEquals(LEGACY_URL, callbackUrl(config(null), message(true)));
  }

  private static String callbackUrl(
      ArchiveValidatorConfiguration config, PipelinesArchiveValidatorMessage message) {
    return ArchiveValidatorFactory.builder()
        .config(config)
        .message(message)
        .build()
        .clbCallbackUrl();
  }

  private static ArchiveValidatorConfiguration config(String orchestratorUrl) {
    ArchiveValidatorConfiguration config = new ArchiveValidatorConfiguration();
    config.clbConfig =
        new ChecklistBankConfiguration(
            "https://clb", "user", "password", LEGACY_URL, "secret", orchestratorUrl);
    return config;
  }

  @SuppressWarnings("unchecked")
  private static PipelinesArchiveValidatorMessage message(boolean orchestrated) {
    PipelinesArchiveValidatorMessage message =
        new PipelinesArchiveValidatorMessage(
            KEY, 1, Set.of(StepType.VALIDATOR_VALIDATE_ARCHIVE.name()), null, "DWCA");
    if (orchestrated) {
      StepHeader header =
          new StepHeader(UUID.randomUUID(), KEY, 1, StepType.VALIDATOR_VALIDATE_ARCHIVE, 1);
      message.setStepHeader(OrchestratorJson.mapper().convertValue(header, Map.class));
    }
    return message;
  }
}
