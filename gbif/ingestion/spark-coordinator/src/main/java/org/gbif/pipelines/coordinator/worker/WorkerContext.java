package org.gbif.pipelines.coordinator.worker;

import org.apache.hadoop.fs.FileSystem;
import org.apache.spark.sql.SparkSession;
import org.gbif.pipelines.core.config.model.PipelinesConfig;

/**
 * What a worker runs with, set up once by {@link StepRequestListener}.
 *
 * @param sparkSession null for workers that don't run Spark in this process
 */
public record WorkerContext(
    PipelinesConfig config, SparkSession sparkSession, FileSystem fileSystem) {}
