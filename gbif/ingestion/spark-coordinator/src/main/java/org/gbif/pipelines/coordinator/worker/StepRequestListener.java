package org.gbif.pipelines.coordinator.worker;

import static org.gbif.pipelines.coordinator.PrometheusMetrics.COMPLETED_DATASETS;
import static org.gbif.pipelines.coordinator.PrometheusMetrics.CONCURRENT_DATASETS;
import static org.gbif.pipelines.coordinator.PrometheusMetrics.DATASETS_ERRORED_COUNT;
import static org.gbif.pipelines.coordinator.PrometheusMetrics.LAST_COMPLETED_MESSAGE_MS;
import static org.gbif.pipelines.coordinator.PrometheusMetrics.LAST_CONSUMED_MESSAGE_FROM_QUEUE_MS;
import static org.gbif.pipelines.coordinator.PrometheusMetrics.LAST_DATASETS_ERROR;
import static org.gbif.pipelines.coordinator.PrometheusMetrics.MESSAGES_READ_FROM_QUEUE;

import java.io.IOException;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.logging.log4j.ThreadContext;
import org.gbif.common.messaging.api.MessagePublisher;
import org.gbif.common.messaging.api.messages.PipelineBasedMessage;
import org.gbif.orchestrator.api.step.StepCompleted;
import org.gbif.orchestrator.api.step.StepHeader;
import org.gbif.orchestrator.api.step.StepType;
import org.gbif.orchestrator.client.OrchestratorReplies;
import org.gbif.pipelines.coordinator.CloseableMessageCallback;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.util.CallbackUtil;

/**
 * Listens for the flow-orchestrator's requests for one step and runs its {@link StepWorker} with
 * its {@link StepRunner}: sets up the file system, keeps the coordinator's pause, drain and
 * metrics, and replies with a {@link StepCompleted}, also when the step fails. There is no legacy
 * path: a message without the orchestrator's step header is logged and dropped.
 */
@Slf4j
public class StepRequestListener<I extends PipelineBasedMessage>
    implements CloseableMessageCallback<I> {

  private final StepType stepType;
  private final StepWorker<I> worker;
  private final StepRunner<I> runner;
  private final PipelinesConfig config;
  private final OrchestratorReplies replies;
  private final AtomicInteger running = new AtomicInteger();

  private WorkerContext context;

  /**
   * @param stepType the orchestrator step this listener runs; requests for another step are failed
   * @param worker what the step does around its pipeline
   * @param runner runs the pipeline
   */
  public StepRequestListener(
      StepType stepType,
      StepWorker<I> worker,
      StepRunner<I> runner,
      PipelinesConfig config,
      MessagePublisher publisher) {
    this(
        stepType,
        worker,
        runner,
        config,
        new OrchestratorReplies(
            publisher,
            config.getOrchestrator().getExchange(),
            config.getOrchestrator().getCompletionRoutingKey()));
  }

  StepRequestListener(
      StepType stepType,
      StepWorker<I> worker,
      StepRunner<I> runner,
      PipelinesConfig config,
      OrchestratorReplies replies) {
    this.stepType = Objects.requireNonNull(stepType, "stepType");
    this.worker = Objects.requireNonNull(worker, "worker");
    this.runner = Objects.requireNonNull(runner, "runner");
    this.config = Objects.requireNonNull(config, "config");
    this.replies = Objects.requireNonNull(replies, "replies");
  }

  @Override
  public void handleMessage(I message) {
    running.incrementAndGet();
    try {
      CallbackUtil.checkIfPaused();
      LAST_CONSUMED_MESSAGE_FROM_QUEUE_MS.set(System.currentTimeMillis());
      MESSAGES_READ_FROM_QUEUE.inc();

      Optional<StepHeader> header = readHeader(message);
      if (header.isEmpty()) {
        return;
      }
      StepCompleted completed = run(message, header.get());
      try {
        replies.send(completed);
      } catch (Exception e) {
        // The step stays dispatched in the orchestrator until its timeout handling.
        log.error("Could not send the {} completion to the orchestrator", completed.outcome(), e);
      }
    } finally {
      ThreadContext.clearMap();
      running.decrementAndGet();
    }
  }

  private Optional<StepHeader> readHeader(I message) {
    try {
      Optional<StepHeader> header = OrchestratorReplies.header(message);
      if (header.isEmpty()) {
        log.warn(
            "{} only runs for the flow-orchestrator; dropped a message without a step header for {}",
            stepType,
            message.getDatasetUuid());
      }
      return header;
    } catch (IllegalArgumentException e) {
      // Without a valid header there is no one to reply to.
      log.error("Dropped a message with an invalid step header: {}", message, e);
      return Optional.empty();
    }
  }

  private StepCompleted run(I message, StepHeader header) {
    ThreadContext.put("datasetKey", String.valueOf(message.getDatasetUuid()));
    ThreadContext.put("attempt", String.valueOf(message.getAttempt()));
    ThreadContext.put("step", stepType.name());
    ThreadContext.put("workflowId", header.workflowId().toString());

    Instant started = Instant.now();
    CONCURRENT_DATASETS.inc();

    try {
      if (header.stepType() != stepType) {
        throw new IllegalArgumentException(
            "This listener runs " + stepType + ", not " + header.stepType());
      }
      log.info(
          "Running {} with {}, step attempt {}",
          stepType,
          runner.getClass().getSimpleName(),
          header.stepAttempt());

      worker.prepare(message, context);
      runner.run(message, context);
      worker.afterRun(message, context);
      StepResult result = worker.result(message, context);

      COMPLETED_DATASETS.inc();
      LAST_COMPLETED_MESSAGE_MS.set(System.currentTimeMillis());

      return OrchestratorReplies.succeeded(header, started, result.outputs(), result.reports());
    } catch (Exception e) {
      log.error("{} failed for {}", stepType, message.getDatasetUuid(), e);

      DATASETS_ERRORED_COUNT.inc();
      LAST_DATASETS_ERROR.set(System.currentTimeMillis());

      return OrchestratorReplies.failed(header, started, e);
    } finally {
      CONCURRENT_DATASETS.dec();
    }
  }

  @Override
  public Class<I> getMessageClass() {
    return worker.messageClass();
  }

  @Override
  public boolean isRunning() {
    return CallbackUtil.isRunning();
  }

  @Override
  public int getRunningCounter() {
    return running.get();
  }

  @Override
  public void init() throws IOException {
    Configuration hadoopConf = new Configuration();
    FileSystem fileSystem;
    if (config.getHdfsSiteConfig() != null && config.getCoreSiteConfig() != null) {
      hadoopConf.addResource(new Path(config.getHdfsSiteConfig()));
      hadoopConf.addResource(new Path(config.getCoreSiteConfig()));
      fileSystem = FileSystem.get(hadoopConf);
    } else {
      log.warn("Using local filesystem - this is suitable for local development only");
      fileSystem = FileSystem.getLocal(hadoopConf);
    }
    context = new WorkerContext(config, fileSystem);
  }

  /** For tests: runs with the given context instead of {@link #init()}. */
  void init(WorkerContext context) {
    this.context = Objects.requireNonNull(context, "context");
  }

  @Override
  public void close() {
    // The file system and any Spark session are shared by the JVM; the coordinator exits after
    // this.
  }
}
