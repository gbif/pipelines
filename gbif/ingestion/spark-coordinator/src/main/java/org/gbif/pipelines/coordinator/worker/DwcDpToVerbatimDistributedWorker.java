package org.gbif.pipelines.coordinator.worker;

import java.util.List;
import org.gbif.api.model.pipelines.StepType;
import org.gbif.common.messaging.api.messages.DwcDpToVerbatimMessage;
import org.gbif.pipelines.util.DistributedUtil;

/**
 * {@link DwcDpToVerbatimWorker} for large data: the conversion runs as the Airflow DAG configured
 * as {@code airflowConfig.validatordwcDpToVerbatimDag}, not in this process.
 */
public class DwcDpToVerbatimDistributedWorker extends DwcDpToVerbatimWorker {

  @Override
  public boolean needsSparkSession() {
    return false;
  }

  @Override
  public void run(DwcDpToVerbatimMessage message, WorkerContext context) throws Exception {
    DistributedUtil.runPipeline(
        context.config(),
        message,
        "validator-dwcdp-to-verbatim",
        context.fileSystem(),
        context.config().getAirflowConfig().getValidatordwcDpToVerbatimDag(),
        // Only names the Spark application.
        StepType.DWCDP_TO_VERBATIM,
        List.of(
            "--containsEvents=" + message.isContainsEvents(),
            "--containsOccurrences=" + message.isContainsOccurrences()));
  }
}
