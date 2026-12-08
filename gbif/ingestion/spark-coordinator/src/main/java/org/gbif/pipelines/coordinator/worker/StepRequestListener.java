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
import org.apache.spark.sql.SparkSession;
import org.gbif.common.messaging.api.MessagePublisher;
import org.gbif.common.messaging.api.messages.PipelineBasedMessage;
import org.gbif.orchestrator.api.step.StepCompleted;
import org.gbif.orchestrator.api.step.StepHeader;
import org.gbif.orchestrator.client.OrchestratorReplies;
import org.gbif.pipelines.coordinator.CloseableMessageCallback;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.util.CallbackUtil;

/**
 * Listens for the flow-orchestrator's requests for one step and runs its {@link StepWorker}: sets
 * up Spark and the file system, keeps the coordinator's pause, drain and metrics, and replies with
 * a {@link StepCompleted}, also when the step fails. There is no legacy path: a message without the
 * orchestrator's step header is logged and dropped.
 */
@Slf4j
public class StepRequestListener<I extends PipelineBasedMessage>
    implements CloseableMessageCallback<I> {

  private final StepWorker<I> worker;
  private final PipelinesConfig config;
  private final String sparkMaster;
  private final OrchestratorReplies replies;
  private final AtomicInteger running = new AtomicInteger();

  private WorkerContext context;

  public StepRequestListener(
      StepWorker<I> worker,
      PipelinesConfig config,
      String sparkMaster,
      MessagePublisher publisher) {
    this(
        worker,
        config,
        sparkMaster,
        new OrchestratorReplies(
            publisher,
            config.getOrchestrator().getExchange(),
            config.getOrchestrator().getCompletionRoutingKey()));
  }

  StepRequestListener(
      StepWorker<I> worker,
      PipelinesConfig config,
      String sparkMaster,
      OrchestratorReplies replies) {
    this.worker = Objects.requireNonNull(worker, "worker");
    this.config = Objects.requireNonNull(config, "config");
    this.sparkMaster = sparkMaster;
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
            worker.stepType(),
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
    ThreadContext.put("step", worker.stepType().name());
    ThreadContext.put("workflowId", header.workflowId().toString());

    Instant started = Instant.now();
    CONCURRENT_DATASETS.inc();

    try {
      if (header.stepType() != worker.stepType()) {
        throw new IllegalArgumentException(
            "This worker runs " + worker.stepType() + ", not " + header.stepType());
      }
      log.info("Running {}, step attempt {}", worker.stepType(), header.stepAttempt());

      worker.prepare(message, context);
      worker.run(message, context);
      StepResult result = worker.result(message, context);

      COMPLETED_DATASETS.inc();
      LAST_COMPLETED_MESSAGE_MS.set(System.currentTimeMillis());

      return OrchestratorReplies.succeeded(header, started, result.outputs(), result.reports());
    } catch (Exception e) {
      log.error("{} failed for {}", worker.stepType(), message.getDatasetUuid(), e);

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
    SparkSession sparkSession = null;
    Configuration hadoopConf;
    if (worker.needsSparkSession()) {
      log.info("Initialising the Spark session for {}", worker.stepType());
      sparkSession =
          SparkSession.builder()
              .appName("pipelines_standalone")
              .master(sparkMaster)
              .config("spark.driver.extraClassPath", "/etc/hadoop/conf")
              .config("spark.executor.extraClassPath", "/etc/hadoop/conf")
              .getOrCreate();
      hadoopConf = sparkSession.sparkContext().hadoopConfiguration();
    } else {
      hadoopConf = new Configuration();
    }

    FileSystem fileSystem;
    if (config.getHdfsSiteConfig() != null && config.getCoreSiteConfig() != null) {
      hadoopConf.addResource(new Path(config.getHdfsSiteConfig()));
      hadoopConf.addResource(new Path(config.getCoreSiteConfig()));
      fileSystem = FileSystem.get(hadoopConf);
    } else {
      log.warn("Using local filesystem - this is suitable for local development only");
      fileSystem = FileSystem.getLocal(hadoopConf);
    }
    context = new WorkerContext(config, sparkSession, fileSystem);
  }

  /** For tests: runs with the given context instead of {@link #init()}. */
  void init(WorkerContext context) {
    this.context = Objects.requireNonNull(context, "context");
  }

  @Override
  public void close() {
    // Spark and the file system are shared by the JVM; the coordinator exits after this.
  }
}
