package org.gbif.pipelines.coordinator.worker;

import java.util.function.BiConsumer;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.SparkSession;
import org.gbif.pipelines.core.config.model.PipelinesConfig;

/** The Spark session for runners that run Spark in the coordinator's process. */
@Slf4j
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class SparkSessions {

  public static SparkSession create(String master, PipelinesConfig config) {
    return create(master, config, (builder, c) -> {});
  }

  /**
   * @param configure adds a step's own Spark settings before the session is created, for example
   *     {@code IndexingPipeline::configSparkSession}
   */
  public static SparkSession create(
      String master,
      PipelinesConfig config,
      BiConsumer<SparkSession.Builder, PipelinesConfig> configure) {
    log.info("Initialising the Spark session, master {}", master);
    SparkSession.Builder builder =
        SparkSession.builder()
            .appName("pipelines_standalone")
            .master(master)
            .config("spark.driver.extraClassPath", "/etc/hadoop/conf")
            .config("spark.executor.extraClassPath", "/etc/hadoop/conf");
    configure.accept(builder, config);
    SparkSession spark = builder.getOrCreate();

    if (config.getHdfsSiteConfig() != null && config.getCoreSiteConfig() != null) {
      Configuration hadoopConf = spark.sparkContext().hadoopConfiguration();
      hadoopConf.addResource(new Path(config.getHdfsSiteConfig()));
      hadoopConf.addResource(new Path(config.getCoreSiteConfig()));
    }
    return spark;
  }
}
