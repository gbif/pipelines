package org.gbif.pipelines.coordinator.worker;

import java.util.Objects;
import org.apache.spark.sql.SparkSession;
import org.gbif.common.messaging.api.messages.DwcDpStageMessage;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.spark.DataPackageConversionPipeline;

/** Stages a DwC-DP data package with Spark in this process. */
public class DwcDpStageStandaloneRunner implements StepRunner<DwcDpStageMessage> {

  private final SparkSession spark;

  public DwcDpStageStandaloneRunner(SparkSession spark) {
    this.spark = Objects.requireNonNull(spark, "spark");
  }

  @Override
  public void run(DwcDpStageMessage message, WorkerContext context) throws Exception {
    PipelinesConfig config = context.config();
    DataPackageConversionPipeline.runCopy(
        new DataPackageConversionPipeline.CopyConfig(
            spark,
            config.getDwcdpNfsRepository(),
            config.getOutputPath(),
            message.getDatasetUuid().toString(),
            message.getAttempt(),
            config.getPartitionSizeInMB() * 1024L * 1024L));
  }
}
