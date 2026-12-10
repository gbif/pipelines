package org.gbif.pipelines.coordinator.worker;

import java.util.ArrayList;
import java.util.Objects;
import org.apache.spark.sql.SparkSession;
import org.gbif.common.messaging.api.messages.PipelinesVerbatimMessage;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.spark.OccurrenceInterpretationPipeline;
import org.gbif.pipelines.util.DistributedUtil;
import org.gbif.pipelines.util.SparkConfUtil;

/** Interprets occurrence records with Spark in this process. */
public class OccurrenceInterpretationStandaloneRunner
    implements StepRunner<PipelinesVerbatimMessage> {

  private final SparkSession spark;

  public OccurrenceInterpretationStandaloneRunner(SparkSession spark) {
    this.spark = Objects.requireNonNull(spark, "spark");
  }

  @Override
  public void run(PipelinesVerbatimMessage message, WorkerContext context) throws Exception {
    PipelinesConfig config = context.config();
    long recordsNumber = DistributedUtil.getRecordsNumber(config, message, context.fileSystem());
    OccurrenceInterpretationPipeline.runInterpretation(
        spark,
        context.fileSystem(),
        config,
        message.getDatasetUuid().toString(),
        message.getAttempt(),
        SparkConfUtil.getNumberOfShards(config, recordsNumber),
        message.getValidationResult().isTripletValid(),
        message.getValidationResult().isOccurrenceIdValid(),
        new ArrayList<>(message.getInterpretTypes()));
  }
}
