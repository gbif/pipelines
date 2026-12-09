package org.gbif.pipelines.coordinator.worker;

import java.util.Objects;
import org.apache.spark.sql.SparkSession;
import org.gbif.common.messaging.api.messages.DwcDpToVerbatimMessage;
import org.gbif.pipelines.spark.DwcDpToVerbatimPipeline;

/** Converts staged DwC-DP data to verbatim records with Spark in this process. */
public class DwcDpToVerbatimStandaloneRunner implements StepRunner<DwcDpToVerbatimMessage> {

  private final SparkSession spark;

  public DwcDpToVerbatimStandaloneRunner(SparkSession spark) {
    this.spark = Objects.requireNonNull(spark, "spark");
  }

  @Override
  public void run(DwcDpToVerbatimMessage message, WorkerContext context) throws Exception {
    DwcDpToVerbatimPipeline.run(
        spark,
        context.fileSystem(),
        context.config(),
        message.getDatasetUuid().toString(),
        message.getAttempt(),
        message.isContainsEvents(),
        message.isContainsOccurrences());
  }
}
