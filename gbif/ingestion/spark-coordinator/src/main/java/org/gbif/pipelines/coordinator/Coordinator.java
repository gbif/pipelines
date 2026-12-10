package org.gbif.pipelines.coordinator;

import static org.gbif.pipelines.spark.ArgsConstants.*;
import static org.gbif.pipelines.spark.Directories.*;
import static org.gbif.pipelines.spark.util.PipelinesConfigUtil.loadConfig;

import com.beust.jcommander.JCommander;
import com.beust.jcommander.Parameter;
import com.beust.jcommander.Parameters;
import io.prometheus.metrics.exporter.httpserver.HTTPServer;
import io.prometheus.metrics.instrumentation.jvm.JvmMetrics;
import java.io.IOException;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import lombok.extern.slf4j.Slf4j;
import org.gbif.api.vocabulary.DatasetType;
import org.gbif.common.messaging.ConnectionParameters;
import org.gbif.common.messaging.DefaultMessagePublisher;
import org.gbif.common.messaging.MessageListener;
import org.gbif.common.messaging.api.MessagePublisher;
import org.gbif.orchestrator.api.step.StepType;
import org.gbif.pipelines.coordinator.worker.DwcDpStageStandaloneRunner;
import org.gbif.pipelines.coordinator.worker.DwcDpStageWorker;
import org.gbif.pipelines.coordinator.worker.DwcDpToVerbatimDistributedRunner;
import org.gbif.pipelines.coordinator.worker.DwcDpToVerbatimStandaloneRunner;
import org.gbif.pipelines.coordinator.worker.DwcDpToVerbatimWorker;
import org.gbif.pipelines.coordinator.worker.IdentifierDistributedRunner;
import org.gbif.pipelines.coordinator.worker.IdentifierStandaloneRunner;
import org.gbif.pipelines.coordinator.worker.IdentifierWorker;
import org.gbif.pipelines.coordinator.worker.OccurrenceInterpretationDistributedRunner;
import org.gbif.pipelines.coordinator.worker.OccurrenceInterpretationStandaloneRunner;
import org.gbif.pipelines.coordinator.worker.OccurrenceInterpretationWorker;
import org.gbif.pipelines.coordinator.worker.SparkSessions;
import org.gbif.pipelines.coordinator.worker.StepRequestListener;
import org.gbif.pipelines.coordinator.worker.ValidatorMetricsDistributedRunner;
import org.gbif.pipelines.coordinator.worker.ValidatorMetricsStandaloneRunner;
import org.gbif.pipelines.coordinator.worker.ValidatorMetricsWorker;
import org.gbif.pipelines.core.config.model.MessagingConfig;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.spark.IdentifiersPipeline;
import org.gbif.pipelines.spark.OccurrenceInterpretationPipeline;
import org.jetbrains.annotations.NotNull;

/** The runnable */
@Slf4j
public class Coordinator {

  @Parameters(separators = "=")
  private static class Args {

    @Parameter(names = "--mode", description = "e.g. INTERPRETATION", required = true)
    private String mode;

    @Parameter(names = CONFIG_PATH_ARG, description = "Path to YAML configuration file")
    private String config = "/tmp/pipelines-spark.yaml";

    @Parameter(
        names = "--listenerThreads",
        description = "Number of queue listener threads (no of parallel messages processed)")
    private int threads = 1;

    @Parameter(names = SPARK_MASTER_ARG, description = "Master - relevant for embedded spark only")
    private String master = "local[*]";

    @Parameter(names = "--queueName", description = "queueName", required = true)
    private String queueName;

    @Parameter(names = "--routingKey", description = "routingKey", required = true)
    private String routingKey;

    @Parameter(names = "--exchange", description = "exchange")
    private String exchange = "occurrence";

    @Parameter(
        names = "--listenerThreadSleepMillis",
        description = "Number of millis to sleep for the listener thread")
    private long listenerThreadSleepMillis = 1000;

    @Parameter(names = "--prometheusPort", description = "metrics port. Set to 0 to disable")
    private int prometheusPort = 9404;
  }

  public static void main(String[] argsv) throws Exception {

    Coordinator.Args args = new Coordinator.Args();
    JCommander jCommander = new JCommander(args);
    jCommander.parse(argsv);
    Mode mode = Mode.valueOf(args.mode);
    PipelinesConfig config = loadConfig(args.config);

    JvmMetrics.builder().register(PrometheusMetrics.PROMETHEUS_REGISTRY);

    // start Prometheus HTTP server
    if (args.prometheusPort > 0) {
      log.info("Starting Prometheus HTTP server on port {}", args.prometheusPort);
      try (HTTPServer httpServer =
          HTTPServer.builder()
              .registry(PrometheusMetrics.PROMETHEUS_REGISTRY)
              .port(args.prometheusPort)
              .buildAndStart()) {
        new Coordinator()
            .start(
                mode,
                config,
                args.queueName,
                args.routingKey,
                args.exchange,
                args.master,
                args.threads,
                args.listenerThreadSleepMillis,
                () -> {
                  try {
                    return createListener(config);
                  } catch (IOException e) {
                    throw new RuntimeException(e);
                  }
                },
                () -> {
                  try {
                    return createPublisher(config);
                  } catch (IOException e) {
                    throw new RuntimeException(e);
                  }
                });
      }
    } else {
      log.info("Prometheus HTTP server disabled");
      new Coordinator()
          .start(
              mode,
              config,
              args.queueName,
              args.routingKey,
              args.exchange,
              args.master,
              args.threads,
              args.listenerThreadSleepMillis,
              () -> {
                try {
                  return createListener(config);
                } catch (IOException e) {
                  throw new RuntimeException(e);
                }
              },
              () -> {
                try {
                  return createPublisher(config);
                } catch (IOException e) {
                  throw new RuntimeException(e);
                }
              });
    }
  }

  public void start(
      Mode mode,
      PipelinesConfig config,
      String queueName,
      String routingKey,
      String exchange,
      String master,
      int threads,
      long threadSleepMillis,
      Supplier<MessageListener> listenerSupplier,
      Supplier<DefaultMessagePublisher> publisherSupplier) {

    Function<MessagePublisher, CloseableMessageCallback> callbackFn =
        switch (mode) {
          case IDENTIFIER -> (messagePublisher ->
              new IdentifierCallback(config, messagePublisher, master));
          case IDENTIFIER_DISTRIBUTED -> (messagePublisher ->
              new IdentifierDistributedCallback(config, messagePublisher));
          case INTERPRETATION -> (messagePublisher ->
              new OccurrenceInterpretationCallback(config, messagePublisher, master));
          case INTERPRETATION_DISTRIBUTED -> (messagePublisher ->
              new OccurrenceInterpretationDistributedCallback(config, messagePublisher));
          case VALIDATOR_IDENTIFIER -> (messagePublisher ->
              new StepRequestListener<>(
                  StepType.VALIDATOR_VERBATIM_TO_IDENTIFIER,
                  new IdentifierWorker(),
                  new IdentifierStandaloneRunner(
                      SparkSessions.create(
                          master, config, IdentifiersPipeline::configSparkSession)),
                  config,
                  messagePublisher));
          case VALIDATOR_IDENTIFIER_DISTRIBUTED -> (messagePublisher ->
              new StepRequestListener<>(
                  StepType.VALIDATOR_VERBATIM_TO_IDENTIFIER,
                  new IdentifierWorker(),
                  new IdentifierDistributedRunner(),
                  config,
                  messagePublisher));
          case VALIDATOR_INTERPRETATION -> (messagePublisher ->
              new StepRequestListener<>(
                  StepType.VALIDATOR_VERBATIM_TO_INTERPRETED,
                  new OccurrenceInterpretationWorker(),
                  new OccurrenceInterpretationStandaloneRunner(
                      SparkSessions.create(
                          master, config, OccurrenceInterpretationPipeline::configSparkSession)),
                  config,
                  messagePublisher));
          case VALIDATOR_INTERPRETATION_DISTRIBUTED -> (messagePublisher ->
              new StepRequestListener<>(
                  StepType.VALIDATOR_VERBATIM_TO_INTERPRETED,
                  new OccurrenceInterpretationWorker(),
                  new OccurrenceInterpretationDistributedRunner(),
                  config,
                  messagePublisher));
          case VALIDATOR_METRICS -> (messagePublisher ->
              new StepRequestListener<>(
                  StepType.VALIDATOR_COLLECT_METRICS,
                  new ValidatorMetricsWorker(),
                  new ValidatorMetricsStandaloneRunner(SparkSessions.create(master, config)),
                  config,
                  messagePublisher));
          case VALIDATOR_METRICS_DISTRIBUTED -> (messagePublisher ->
              new StepRequestListener<>(
                  StepType.VALIDATOR_COLLECT_METRICS,
                  new ValidatorMetricsWorker(),
                  new ValidatorMetricsDistributedRunner(),
                  config,
                  messagePublisher));
          case EVENTS_INTERPRETATION -> (messagePublisher ->
              new EventsInterpretationCallback(config, messagePublisher, master));
          case EVENTS_INTERPRETATION_DISTRIBUTED -> (messagePublisher ->
              new EventsInterpretationDistributedCallback(config, messagePublisher));
          case TABLEBUILD -> (messagePublisher ->
              new OccurrenceTableBuildCallback(
                  config, messagePublisher, master, "occurrence", OCCURRENCE_HDFS));
          case TABLEBUILD_DISTRIBUTED -> (messagePublisher ->
              new OccurrenceTableBuildDistributedCallback(
                  config, messagePublisher, "occurrence", OCCURRENCE_HDFS));
          case EVENTS_TABLEBUILD -> (messagePublisher ->
              new EventsTableBuildCallback(config, messagePublisher, master, "event", EVENT_HDFS));
          case EVENTS_TABLEBUILD_DISTRIBUTED -> (messagePublisher ->
              new EventsTableBuildDistributedCallback(
                  config, messagePublisher, "event", EVENT_HDFS));
          case INDEXING -> (messagePublisher ->
              new OccurrenceIndexingCallback(config, messagePublisher, master));
          case INDEXING_DISTRIBUTED -> (messagePublisher ->
              new OccurrenceIndexingDistributedCallback(config, messagePublisher));
          case EVENTS_INDEXING -> (messagePublisher ->
              new EventsIndexingCallback(config, messagePublisher, master));
          case EVENTS_INDEXING_DISTRIBUTED -> (messagePublisher ->
              new EventsIndexingDistributedCallback(config, messagePublisher));
          case FRAGMENTER -> (messagePublisher ->
              new FragmenterCallback(config, messagePublisher, master));
          case FRAGMENTER_DISTRIBUTED -> (messagePublisher ->
              new FragmenterDistributedCallback(config, messagePublisher));
          case OCCURRENCE_DELETION -> (messagePublisher ->
              new DatasetDeleteCallback(config, master, DatasetType.OCCURRENCE));
          case EVENT_DELETION -> (messagePublisher ->
              new DatasetDeleteCallback(config, master, DatasetType.SAMPLING_EVENT));
          case VALIDATOR_DWCDP_STAGE -> (messagePublisher ->
              new StepRequestListener<>(
                  StepType.VALIDATOR_DWCDP_STAGE,
                  new DwcDpStageWorker(),
                  new DwcDpStageStandaloneRunner(SparkSessions.create(master, config)),
                  config,
                  messagePublisher));
          case VALIDATOR_DWCDP_TO_VERBATIM_STANDALONE -> (messagePublisher ->
              new StepRequestListener<>(
                  StepType.VALIDATOR_DWCDP_TO_VERBATIM,
                  new DwcDpToVerbatimWorker(),
                  new DwcDpToVerbatimStandaloneRunner(SparkSessions.create(master, config)),
                  config,
                  messagePublisher));
          case VALIDATOR_DWCDP_TO_VERBATIM_DISTRIBUTED -> (messagePublisher ->
              new StepRequestListener<>(
                  StepType.VALIDATOR_DWCDP_TO_VERBATIM,
                  new DwcDpToVerbatimWorker(),
                  new DwcDpToVerbatimDistributedRunner(),
                  config,
                  messagePublisher));
          case DWCDP_STAGE_STANDALONE -> (messagePublisher ->
              new DwcDpStageCallback(config, messagePublisher, master));
          case DWCDP_TO_VERBATIM_STANDALONE -> (messagePublisher ->
              new DwcDpToVerbatimCallback(config, messagePublisher, master));
          case DWCDP_TO_VERBATIM_DISTRIBUTED -> (messagePublisher ->
              new DwcDpToVerbatimDistributedCallback(config, messagePublisher, master));
          default -> throw new IllegalArgumentException(
              "Unknown mode: "
                  + mode
                  + ". Recognized modes are: "
                  + Stream.of(Mode.values()).map(Enum::name).collect(Collectors.joining(",")));
        };

    log.info(
        "Running {}, listening to queue: {} on virtual host {}",
        mode,
        queueName,
        config.getStandalone().getMessaging().getVirtualHost());

    // create listener and publisher up-front using the supplied factories
    try (MessageListener listener = listenerSupplier.get();
        DefaultMessagePublisher publisher = publisherSupplier.get();
        CloseableMessageCallback callback = callbackFn.apply(publisher)) {

      // initialise spark session & filesystem
      callback.init();

      // Start the listener
      listener.listen(queueName, routingKey, exchange, threads, callback);

      boolean listening = true;

      // Keep running until shutdown
      while (callback.isRunning() || callback.getRunningCounter() > 0) {
        try {
          if (listening && !callback.isRunning()) {
            log.info(
                "Pausing queue listener....will not take more messages from processing queue {}. Waiting for {} dataset to finish",
                queueName,
                callback.getRunningCounter());
            listener.pauseQueue(queueName);
            listening = false;
          }
          if (log.isTraceEnabled()) {
            log.trace(
                "Waiting for queue to finish. Sleeping {}. Accepting new datasets: {}, Executing now count: {}",
                threadSleepMillis,
                callback.isRunning(),
                callback.getRunningCounter());
          }

          Thread.sleep(threadSleepMillis);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }

      log.info(
          "Running status {}, datasets running {}",
          callback.isRunning(),
          callback.getRunningCounter());
      log.info("No longer running and no active datasets. Proceeding to shutdown.");

    } catch (Exception e) {
      log.error("Error starting standalone", e);
    }

    log.info("Exiting Standalone.");
  }

  @NotNull
  private static MessageListener createListener(PipelinesConfig pipelinesConfig)
      throws IOException {
    MessagingConfig messagingConfig = pipelinesConfig.getStandalone().getMessaging();
    return new MessageListener(
        new ConnectionParameters(
            messagingConfig.getHost(),
            messagingConfig.getPort(),
            messagingConfig.getUsername(),
            messagingConfig.getPassword(),
            messagingConfig.getVirtualHost()),
        messagingConfig.getPrefetchCount());
  }

  @NotNull
  private static DefaultMessagePublisher createPublisher(PipelinesConfig pipelinesConfig)
      throws IOException {
    MessagingConfig messagingConfig = pipelinesConfig.getStandalone().getMessaging();
    return new DefaultMessagePublisher(
        new ConnectionParameters(
            messagingConfig.getHost(),
            messagingConfig.getPort(),
            messagingConfig.getUsername(),
            messagingConfig.getPassword(),
            messagingConfig.getVirtualHost()));
  }

  public enum Mode {
    IDENTIFIER,
    IDENTIFIER_DISTRIBUTED,
    INTERPRETATION,
    INTERPRETATION_DISTRIBUTED,
    EVENTS_INTERPRETATION,
    EVENTS_INTERPRETATION_DISTRIBUTED,
    TABLEBUILD,
    TABLEBUILD_DISTRIBUTED,
    EVENTS_TABLEBUILD,
    EVENTS_TABLEBUILD_DISTRIBUTED,
    INDEXING,
    INDEXING_DISTRIBUTED,
    EVENTS_INDEXING,
    EVENTS_INDEXING_DISTRIBUTED,
    FRAGMENTER,
    FRAGMENTER_DISTRIBUTED,
    OCCURRENCE_DELETION,
    EVENT_DELETION,
    VALIDATOR_IDENTIFIER,
    VALIDATOR_IDENTIFIER_DISTRIBUTED,
    VALIDATOR_INTERPRETATION,
    VALIDATOR_INTERPRETATION_DISTRIBUTED,
    VALIDATOR_METRICS,
    VALIDATOR_METRICS_DISTRIBUTED,
    VALIDATOR_DWCDP_STAGE,
    VALIDATOR_DWCDP_TO_VERBATIM_STANDALONE,
    VALIDATOR_DWCDP_TO_VERBATIM_DISTRIBUTED,
    DWCDP_STAGE_STANDALONE,
    DWCDP_TO_VERBATIM_STANDALONE,
    DWCDP_TO_VERBATIM_DISTRIBUTED
  }
}
