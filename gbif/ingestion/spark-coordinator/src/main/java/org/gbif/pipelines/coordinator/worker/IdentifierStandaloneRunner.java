package org.gbif.pipelines.coordinator.worker;

import java.util.Objects;
import org.apache.spark.sql.SparkSession;
import org.gbif.common.messaging.api.messages.PipelinesVerbatimMessage;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.spark.IdentifiersPipeline;
import org.gbif.pipelines.util.DistributedUtil;
import org.gbif.pipelines.util.SparkConfUtil;

/** Validates identifiers with Spark in this process. */
public class IdentifierStandaloneRunner implements StepRunner<PipelinesVerbatimMessage> {

  private final SparkSession spark;

  public IdentifierStandaloneRunner(SparkSession spark) {
    this.spark = Objects.requireNonNull(spark, "spark");
  }

  @Override
  public void run(PipelinesVerbatimMessage message, WorkerContext context) throws Exception {
    PipelinesConfig config = context.config();
    long recordsNumber = DistributedUtil.getRecordsNumber(config, message, context.fileSystem());
    IdentifiersPipeline.runValidation(
        spark,
        context.fileSystem(),
        config,
        message.getDatasetUuid().toString(),
        message.getAttempt(),
        SparkConfUtil.getNumberOfShards(config, recordsNumber),
        message.getValidationResult().isTripletValid(),
        message.getValidationResult().isOccurrenceIdValid(),
        Boolean.TRUE.equals(message.getValidationResult().getUseExtendedRecordId()));
  }
}
