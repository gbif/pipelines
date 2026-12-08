package org.gbif.pipelines.coordinator.worker;

import org.gbif.common.messaging.api.messages.PipelineBasedMessage;
import org.gbif.orchestrator.api.step.StepType;

/**
 * The work of one step that the flow-orchestrator dispatches. It knows nothing about messaging,
 * validator-ws or the legacy step chain: {@link StepRequestListener} receives the request, runs the
 * worker and replies to the orchestrator.
 *
 * @param <I> the postal message the step request arrives as
 */
public interface StepWorker<I extends PipelineBasedMessage> {

  /** The orchestrator step this worker runs; requests for another step are failed. */
  StepType stepType();

  /** The message class of the step request. */
  Class<I> messageClass();

  /**
   * Whether the work runs Spark in this process. A worker that only triggers an Airflow DAG gets no
   * Spark session, just the file system.
   */
  default boolean needsSparkSession() {
    return true;
  }

  /** Runs before {@link #run}, for example to read the data shape from the step's input. */
  default void prepare(I message, WorkerContext context) throws Exception {}

  /** Does the work. An exception fails the step, with the exception as its diagnostic. */
  void run(I message, WorkerContext context) throws Exception;

  /** The outputs for later steps and the reports of a successful run. */
  default StepResult result(I message, WorkerContext context) throws Exception {
    return StepResult.none();
  }
}
