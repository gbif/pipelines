package org.gbif.pipelines.coordinator.worker;

import java.util.Objects;
import org.apache.spark.sql.SparkSession;
import org.gbif.common.messaging.api.messages.PipelinesInterpretedMessage;
import org.gbif.pipelines.spark.ValidatorMetricsPipeline;

/** Collects validation metrics with Spark in this process. */
public class ValidatorMetricsStandaloneRunner implements StepRunner<PipelinesInterpretedMessage> {

  private final SparkSession spark;

  public ValidatorMetricsStandaloneRunner(SparkSession spark) {
    this.spark = Objects.requireNonNull(spark, "spark");
  }

  @Override
  public void run(PipelinesInterpretedMessage message, WorkerContext context) throws Exception {
    ValidatorMetricsPipeline.run(
        spark,
        context.fileSystem(),
        context.config(),
        message.getDatasetUuid().toString(),
        message.getAttempt());
  }
}
