package org.gbif.pipelines.coordinator.worker;

import org.apache.hadoop.fs.FileSystem;
import org.gbif.pipelines.core.config.model.PipelinesConfig;

/** What a worker and its runner work with, set up once by {@link StepRequestListener}. */
public record WorkerContext(PipelinesConfig config, FileSystem fileSystem) {}
