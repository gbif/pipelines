package org.gbif.pipelines.coordinator;

import static org.gbif.pipelines.spark.Directories.EVENT_JSON;
import static org.gbif.pipelines.util.DistributedUtil.getRecordsNumber;

import java.io.IOException;
import java.util.Set;
import lombok.extern.slf4j.Slf4j;
import org.apache.spark.sql.SparkSession;
import org.gbif.api.model.pipelines.StepType;
import org.gbif.api.vocabulary.DatasetType;
import org.gbif.common.messaging.api.MessageCallback;
import org.gbif.common.messaging.api.MessagePublisher;
import org.gbif.common.messaging.api.messages.PipelinesEventsInterpretedMessage;
import org.gbif.common.messaging.api.messages.PipelinesEventsMessage;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.spark.EventInterpretationPipeline;
import org.gbif.pipelines.spark.OccurrenceInterpretationPipeline;
import org.gbif.pipelines.spark.util.S3Uploader;
import org.gbif.pipelines.util.CleanupUtil;
import org.gbif.pipelines.util.SparkConfUtil;

@Slf4j
public class EventsInterpretationCallback
    extends PipelinesCallback<PipelinesEventsMessage, PipelinesEventsInterpretedMessage>
    implements MessageCallback<PipelinesEventsMessage> {

  public EventsInterpretationCallback(
      PipelinesConfig pipelinesConfig, MessagePublisher publisher, String master) {
    super(pipelinesConfig, publisher, master);
  }

  @Override
  protected boolean isMessageCorrect(PipelinesEventsMessage message) {
    log.info("Checking dataset type: {}", message.getDatasetType());
    log.debug("Full message: {}", message);
    return message.getDatasetType() == DatasetType.SAMPLING_EVENT;
  }

  @Override
  protected void configSparkSession(SparkSession.Builder sparkBuilder, PipelinesConfig config) {
    OccurrenceInterpretationPipeline.configSparkSession(sparkBuilder, config);
  }

  @Override
  protected StepType getStepType() {
    return StepType.EVENTS_VERBATIM_TO_INTERPRETED;
  }

  @Override
  protected void runPipeline(PipelinesEventsMessage message) throws Exception {

    Long recordsNumber = getRecordsNumber(pipelinesConfig, message, fileSystem);
    int numberOfShards = SparkConfUtil.getNumberOfShards(pipelinesConfig, recordsNumber);

    // Run interpretation
    EventInterpretationPipeline.runEventInterpretation(
        sparkSession,
        fileSystem,
        pipelinesConfig,
        message.getDatasetUuid().toString(),
        message.getAttempt(),
        numberOfShards);

    // After a successful run, cleanup previous attempts
    CleanupUtil.cleanupPreviousOnSuccess(
        pipelinesConfig,
        fileSystem,
        message.getDatasetUuid().toString(),
        Set.of(message.getAttempt().toString()));
  }

  /**
   * On successful completion, copy the simple event output to S3. Only attempted when an S3
   * configuration is present.
   */
  @Override
  protected void onSuccess(PipelinesEventsMessage message) {
    if (!S3Uploader.isConfigured(pipelinesConfig)) {
      return;
    }
    S3Uploader.copyEventToS3(
        pipelinesConfig, fileSystem, message.getDatasetUuid().toString(), message.getAttempt());
  }

  @Override
  protected String getMetaFileName() {
    return EventInterpretationPipeline.METRICS_FILENAME;
  }

  public PipelinesEventsInterpretedMessage createOutgoingMessage(PipelinesEventsMessage message) {

    Boolean repeatAttempt = null;
    try {
      repeatAttempt = pathExists(message, EVENT_JSON);
    } catch (IOException e) {
      log.warn("Failed to check for existing event-json path", e);
    }
    return new PipelinesEventsInterpretedMessage(
        message.getDatasetUuid(),
        message.getAttempt(),
        message.getPipelineSteps(),
        message.getNumberOfOccurrenceRecords(),
        message.getNumberOfEventRecords(),
        message.getResetPrefix(),
        message.getExecutionId(),
        message.getEndpointType(),
        message.getInterpretTypes(),
        repeatAttempt,
        message.getRunner());
  }

  @Override
  public Class<PipelinesEventsMessage> getMessageClass() {
    return PipelinesEventsMessage.class;
  }
}
