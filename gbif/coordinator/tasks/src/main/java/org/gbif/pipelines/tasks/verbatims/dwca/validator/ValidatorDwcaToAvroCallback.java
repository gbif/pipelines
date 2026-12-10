/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.gbif.pipelines.tasks.verbatims.dwca.validator;

import static org.gbif.api.model.pipelines.InterpretationType.RecordType.getAllValidatorInterpretationAsString;
import static org.gbif.pipelines.common.utils.PathUtil.buildDwcaInputPath;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import lombok.Builder;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.file.CodecFactory;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.gbif.api.model.crawler.DwcaValidationReport;
import org.gbif.api.model.crawler.OccurrenceValidationReport;
import org.gbif.api.model.pipelines.PipelinesWorkflow;
import org.gbif.api.model.pipelines.StepType;
import org.gbif.api.vocabulary.DatasetType;
import org.gbif.common.messaging.AbstractMessageCallback;
import org.gbif.common.messaging.api.MessagePublisher;
import org.gbif.common.messaging.api.messages.PipelinesDwcaMessage;
import org.gbif.common.messaging.api.messages.PipelinesVerbatimMessage;
import org.gbif.converters.DwcaToAvroConverter;
import org.gbif.dwc.Archive;
import org.gbif.dwc.UnsupportedArchiveException;
import org.gbif.dwc.terms.DwcTerm;
import org.gbif.dwc.terms.Term;
import org.gbif.orchestrator.api.step.OutputKeys;
import org.gbif.orchestrator.api.step.StepCompleted;
import org.gbif.orchestrator.api.step.StepHeader;
import org.gbif.orchestrator.client.OrchestratorReplies;
import org.gbif.pipelines.common.PipelinesVariables;
import org.gbif.pipelines.common.configs.OrchestratorConfiguration;
import org.gbif.pipelines.common.process.RecordCountReader;
import org.gbif.pipelines.common.utils.HdfsUtils;
import org.gbif.pipelines.core.pojo.HdfsConfigs;
import org.gbif.pipelines.core.utils.DwcaUtils;
import org.gbif.pipelines.core.utils.FsUtils;
import org.gbif.pipelines.tasks.StepHandler;
import org.gbif.pipelines.tasks.ValidatorCallback;
import org.gbif.registry.ws.client.DatasetClient;
import org.gbif.registry.ws.client.pipelines.PipelinesHistoryClient;
import org.gbif.validator.ws.client.ValidationWsClient;

/** Callback that is called when the {@link PipelinesDwcaMessage} is received. */
@Slf4j
@Builder
public class ValidatorDwcaToAvroCallback extends AbstractMessageCallback<PipelinesDwcaMessage>
    implements StepHandler<PipelinesDwcaMessage, PipelinesVerbatimMessage> {

  private final ValidatorDwcaToAvroConfiguration config;
  private final MessagePublisher publisher;
  private final PipelinesHistoryClient historyClient;
  private final DatasetClient datasetClient;
  private final ValidationWsClient validationClient;

  @Override
  public void handleMessage(PipelinesDwcaMessage message) {
    log.debug("Handling DwcaToAvroValidatorCallback for message: {}", message);
    Optional<StepHeader> header = OrchestratorReplies.header(message);
    if (header.isPresent()) {
      handleForOrchestrator(message, header.get());
      return;
    }
    ValidatorCallback.<PipelinesDwcaMessage, PipelinesVerbatimMessage>builder()
        .datasetClient(datasetClient)
        .validationClient(validationClient)
        .config(config)
        .stepType(StepType.VALIDATOR_DWCA_TO_VERBATIM)
        .publisher(publisher)
        .message(message)
        .handler(this)
        .build()
        .handleMessage();
  }

  /**
   * Orchestrator mode: converts the archive (as for validator-ws), then replies with what the
   * shared steps need instead of sending the next message: the record counts, the dataset type, the
   * interpretation types, and the identifier flags. The orchestrator built the message from the
   * archive check, so only its dataset type is required (no crawler report).
   */
  void handleForOrchestrator(PipelinesDwcaMessage message, StepHeader header) {
    Instant started = Instant.now();
    StepCompleted completed;
    try {
      if (message.getDatasetType() == null) {
        throw new IllegalArgumentException("No dataset type in " + message);
      }
      createRunnable(message).run();
      writeOccurrenceTerms(message);
      completed =
          OrchestratorReplies.succeeded(header, started, orchestratorOutputs(message), List.of());
    } catch (Exception e) {
      log.error("DwC-A to verbatim of {} failed", message.getDatasetUuid(), e);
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

  /**
   * As {@link #createOutgoingMessage} puts them in the next message: occurrence (and for sampling
   * events, event) counts from the conversion's meta file, the archive's extensions plus the
   * validator interpretation types, and the identifier flags. The legacy message carried a fixed
   * crawler report, which made both identifier flags true; they stay true.
   */
  private Map<String, String> orchestratorOutputs(PipelinesDwcaMessage message) throws IOException {
    long occurrences = recordCount(message, PipelinesVariables.Metrics.ARCHIVE_TO_OCC_COUNT);
    long events =
        message.getDatasetType() == DatasetType.SAMPLING_EVENT
            ? recordCount(message, PipelinesVariables.Metrics.ARCHIVE_TO_ER_COUNT)
            : 0L;
    Map<String, String> outputs = new LinkedHashMap<>();
    outputs.put(OutputKeys.DATASET_TYPE, message.getDatasetType().name());
    outputs.put(OutputKeys.OCCURRENCE_RECORDS, String.valueOf(occurrences));
    outputs.put(OutputKeys.EVENT_RECORDS, String.valueOf(events));
    outputs.put(OutputKeys.INTERPRET_TYPES, String.join(",", interpretTypes(message)));
    outputs.put(OutputKeys.TRIPLET_VALID, "true");
    outputs.put(OutputKeys.OCCURRENCE_ID_VALID, "true");
    return outputs;
  }

  /**
   * Writes the terms the archive declares for its occurrence file next to verbatim.avro, for the
   * validator metrics job. validator-ws had them from the archive check: the metrics count
   * interpreted values for each declared term, so a column empty in every record still shows 0. Not
   * fatal: without the file the metrics job uses the terms present in the data.
   */
  private void writeOccurrenceTerms(PipelinesDwcaMessage message) {
    org.apache.hadoop.fs.Path path =
        HdfsUtils.buildOutputPath(
            config.stepConfig.repositoryPath,
            message.getDatasetUuid().toString(),
            message.getAttempt().toString(),
            PipelinesVariables.Pipeline.OCCURRENCE_TERMS_FILENAME);
    try {
      Archive archive =
          DwcaUtils.fromLocationSkipValidation(
              buildDwcaInputPath(config.archiveRepository, message.getDatasetUuid()));
      byte[] json = new ObjectMapper().writeValueAsBytes(occurrenceTerms(archive));
      HdfsConfigs hdfsConfigs =
          HdfsConfigs.create(config.stepConfig.hdfsSiteConfig, config.stepConfig.coreSiteConfig);
      FileSystem fs = FsUtils.createParentDirectories(hdfsConfigs, path);
      try (FSDataOutputStream out = fs.create(path, true)) {
        out.write(json);
      }
    } catch (Exception e) {
      log.warn("Could not write the occurrence terms to {}", path, e);
    }
  }

  /**
   * The terms declared for the archive's occurrence data: the core if it holds occurrences, and any
   * occurrence extension (an event archive), as validator-ws took them from the archive check.
   */
  static List<String> occurrenceTerms(Archive archive) {
    return Stream.concat(Stream.of(archive.getCore()), archive.getExtensions().stream())
        .filter(file -> file != null && DwcTerm.Occurrence.equals(file.getRowType()))
        .flatMap(file -> file.getTerms().stream())
        .map(Term::qualifiedName)
        .distinct()
        .sorted()
        .toList();
  }

  private long recordCount(PipelinesDwcaMessage message, String metric) throws IOException {
    return RecordCountReader.builder()
        .stepConfig(config.stepConfig)
        .datasetKey(message.getDatasetUuid().toString())
        .attempt(message.getAttempt().toString())
        .metaFileName(config.metaFileName)
        .metricName(metric)
        .build()
        .get();
  }

  /**
   * The archive's extensions and all validator interpretation types; the configured ones if the
   * archive can't be read.
   */
  private Set<String> interpretTypes(PipelinesDwcaMessage message) {
    try {
      Archive archive =
          DwcaUtils.fromLocationSkipValidation(
              buildDwcaInputPath(config.archiveRepository, message.getDatasetUuid()));
      return interpretTypes(DwcaUtils.getExtensionAsTerms(archive));
    } catch (IllegalStateException | UnsupportedArchiveException ex) {
      log.warn(ex.getMessage(), ex);
      return new TreeSet<>(config.interpretTypes);
    }
  }

  /**
   * The archive's extension types (unknown extensions map to null and are dropped) and all
   * validator interpretation types, sorted. Nulls are filtered before the TreeSet, which rejects
   * them (even in remove).
   */
  static Set<String> interpretTypes(Set<String> extensionTypes) {
    Set<String> types =
        extensionTypes.stream()
            .filter(Objects::nonNull)
            .collect(Collectors.toCollection(TreeSet::new));
    types.addAll(getAllValidatorInterpretationAsString());
    return types;
  }

  @Override
  public String getRouting() {
    return PipelinesDwcaMessage.VALIDATOR_ROUTING_KEY;
  }

  /** Only correct messages can be handled, by now is only OCCURRENCE type messages */
  @Override
  public boolean isMessageCorrect(PipelinesDwcaMessage message) {
    boolean isMessageValid =
        message.getDatasetType() != null && message.getValidationReport().isValid();
    if (!isMessageValid) {
      log.info(
          "Skipping the task, because of the message is not valid, data type is {}, validation report is valid = {}, reason = {}",
          message.getDatasetType(),
          message.getValidationReport().isValid(),
          message.getValidationReport().getInvalidationReason());
    }
    boolean isReportValid = isReportValid(message);
    if (!isReportValid) {
      log.info(
          "Skipping the task, because of the validation report is missed or there are no records");
    }
    return isMessageValid && isReportValid;
  }

  private boolean isReportValid(PipelinesDwcaMessage message) {
    DwcaValidationReport report = message.getValidationReport();

    boolean isValidOccurrenceReport =
        report.getOccurrenceReport() != null
            && (report.getOccurrenceReport().getUniqueOccurrenceIds() > 0
                || report.getOccurrenceReport().getUniqueTriplets() > 0);

    boolean isValidGenericReport =
        message.getValidationReport().getGenericReport() != null
            && message.getValidationReport().getGenericReport().getCheckedRecords() > 0
            && message.getDatasetType() != DatasetType.CHECKLIST;

    if (!config.stepConfig.eventsEnabled
        && message.getDatasetType() == DatasetType.SAMPLING_EVENT) {
      isValidGenericReport = false;
    }

    return isValidOccurrenceReport || isValidGenericReport;
  }

  /** Main message processing logic converts a DwCA archive to an avro file. */
  @Override
  public Runnable createRunnable(PipelinesDwcaMessage message) {
    return () -> {
      UUID datasetId = message.getDatasetUuid();
      String attempt = String.valueOf(message.getAttempt());

      // Calculates and checks the existence of DwC Archive
      Path inputPath = buildDwcaInputPath(config.archiveRepository, datasetId);

      // Calculates the export path of avro as an extended record
      org.apache.hadoop.fs.Path outputPath =
          HdfsUtils.buildOutputPath(
              config.stepConfig.repositoryPath, datasetId.toString(), attempt, config.fileName);

      // Calculates the metadata path, the YAML file with the total number of converted records
      org.apache.hadoop.fs.Path metaPath =
          HdfsUtils.buildOutputPath(
              config.stepConfig.repositoryPath, datasetId.toString(), attempt, config.metaFileName);

      HdfsConfigs hdfsConfigs =
          HdfsConfigs.create(config.stepConfig.hdfsSiteConfig, config.stepConfig.coreSiteConfig);
      // Run the main conversion process
      DwcaToAvroConverter.create()
          .codecFactory(CodecFactory.fromString(config.avroConfig.compressionType))
          .syncInterval(config.avroConfig.syncInterval)
          .hdfsConfigs(hdfsConfigs)
          .inputPath(inputPath)
          .outputPath(outputPath)
          .metaPath(metaPath)
          .skipDeletion(true)
          .convert();
    };
  }

  @SneakyThrows
  @Override
  public PipelinesVerbatimMessage createOutgoingMessage(PipelinesDwcaMessage message) {
    Objects.requireNonNull(message.getEndpointType(), "endpointType can't be NULL!");

    Set<String> interpretedTypes = config.interpretTypes;

    try {
      Path inputPath = buildDwcaInputPath(config.archiveRepository, message.getDatasetUuid());
      Archive archive = DwcaUtils.fromLocationSkipValidation(inputPath);

      if (message.getPipelineSteps().isEmpty()) {
        PipelinesWorkflow.Graph<StepType> workflow;
        workflow = PipelinesWorkflow.getValidatorWorkflow();

        StepType type = StepType.VALIDATOR_VERBATIM_TO_IDENTIFIER;

        Set<String> steps =
            workflow.getAllNodesFor(Collections.singleton(type)).stream()
                .map(StepType::name)
                .collect(Collectors.toSet());

        message.setPipelineSteps(steps);
      }

      // Calculates and checks the existence of DwC Archive
      Set<String> allInterpretationAsString = getAllValidatorInterpretationAsString();

      interpretedTypes = DwcaUtils.getExtensionAsTerms(archive);
      interpretedTypes.addAll(allInterpretationAsString);
      interpretedTypes.remove(null);
    } catch (IllegalStateException | UnsupportedArchiveException ex) {
      Set<String> steps =
          PipelinesWorkflow.getOccurrenceWorkflow().getAllNodes().stream()
              .map(StepType::name)
              .collect(Collectors.toSet());
      message.setPipelineSteps(steps);
      log.warn(ex.getMessage(), ex);
    }

    // Common variables
    OccurrenceValidationReport report = message.getValidationReport().getOccurrenceReport();

    Long dwcaRecordsNumber = null;
    if (message.getDatasetType() == DatasetType.SAMPLING_EVENT) {
      dwcaRecordsNumber =
          RecordCountReader.builder()
              .stepConfig(config.stepConfig)
              .datasetKey(message.getDatasetUuid().toString())
              .attempt(message.getAttempt().toString())
              .metaFileName(config.metaFileName)
              .metricName(PipelinesVariables.Metrics.ARCHIVE_TO_ER_COUNT)
              .build()
              .get();
    }

    long dwcaOccurrenceRecordsNumber =
        RecordCountReader.builder()
            .stepConfig(config.stepConfig)
            .datasetKey(message.getDatasetUuid().toString())
            .attempt(message.getAttempt().toString())
            .metaFileName(config.metaFileName)
            .metricName(PipelinesVariables.Metrics.ARCHIVE_TO_OCC_COUNT)
            .build()
            .get();

    PipelinesVerbatimMessage.ValidationResult validationResult =
        new PipelinesVerbatimMessage.ValidationResult(
            tripletsValid(report),
            occurrenceIdsValid(report),
            null,
            dwcaOccurrenceRecordsNumber,
            dwcaRecordsNumber);

    // this is a deliberate hack (see issue https://github.com/gbif/pipelines/issues/885)
    DatasetType datasetType = message.getDatasetType();

    return new PipelinesVerbatimMessage(
        message.getDatasetUuid(),
        message.getAttempt(),
        interpretedTypes,
        message.getPipelineSteps(),
        null,
        message.getEndpointType(),
        null,
        validationResult,
        null,
        null,
        datasetType);
  }

  /**
   * For XML datasets triplets are always valid. For DwC-A datasets triplets are valid if there are
   * more than 0 unique triplets in the dataset, and exactly 0 triplets referenced by more than one
   * record.
   */
  private boolean tripletsValid(OccurrenceValidationReport report) {
    if (report == null) {
      return true;
    }
    return report.getUniqueTriplets() > 0
        && report.getCheckedRecords() - report.getRecordsWithInvalidTriplets()
            == report.getUniqueTriplets();
  }

  /**
   * For XML datasets occurrenceIds are always accepted. For DwC-A datasets occurrenceIds are valid
   * if each record has a unique occurrenceId.
   */
  private boolean occurrenceIdsValid(OccurrenceValidationReport report) {
    if (report == null) {
      return true;
    }
    return report.getCheckedRecords() > 0
        && report.getUniqueOccurrenceIds() == report.getCheckedRecords();
  }
}
