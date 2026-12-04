package org.gbif.pipelines.util;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.core.config.model.S3Config;
import org.gbif.pipelines.spark.Directories;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

/**
 * Copies pipeline outputs from the pipelines filesystem (HDFS) to an S3 bucket using the layout
 *
 * <pre>
 *   &lt;datasetUUID&gt;/&lt;attempt&gt;/Occurrence/...   (occurrence pipelines)
 *   &lt;datasetUUID&gt;/&lt;attempt&gt;/Event/...        (event pipelines)
 * </pre>
 */
@Slf4j
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public class S3CopyUtil {

  /** S3 folder name for simple occurrence output */
  public static final String OCCURRENCE_FOLDER = "Occurrence";

  /** S3 folder name for simple event output */
  public static final String EVENT_FOLDER = "Event";

  /**
   * @return true if an S3 configuration with a bucket is present
   */
  public static boolean isConfigured(PipelinesConfig config) {
    return config.getS3Config() != null && config.getS3Config().isConfigured();
  }

  /**
   * Copies the simple occurrence output for the given dataset attempt to {@code
   * <datasetUUID>/<attempt>/Occurrence} in the configured bucket. Does nothing if S3 is not
   * configured or the source directory doesn't exist.
   */
  public static void copyOccurrenceToS3(
      PipelinesConfig config, FileSystem fileSystem, String datasetId, Integer attempt) {
    copyToS3(
        config, fileSystem, datasetId, attempt, Directories.SIMPLE_OCCURRENCE, OCCURRENCE_FOLDER);
  }

  /**
   * Copies the simple event output for the given dataset attempt to {@code
   * <datasetUUID>/<attempt>/Event} in the configured bucket. Does nothing if S3 is not configured
   * or the source directory doesn't exist.
   */
  public static void copyEventToS3(
      PipelinesConfig config, FileSystem fileSystem, String datasetId, Integer attempt) {
    copyToS3(config, fileSystem, datasetId, attempt, Directories.SIMPLE_EVENT, EVENT_FOLDER);
  }

  private static void copyToS3(
      PipelinesConfig config,
      FileSystem fileSystem,
      String datasetId,
      Integer attempt,
      String sourceDirectory,
      String targetFolder) {

    if (!isConfigured(config)) {
      log.debug("S3 copy not configured, skipping for dataset {}", datasetId);
      return;
    }

    S3Config s3Config = config.getS3Config();
    try (S3Client s3 = createClient(s3Config)) {
      Path source =
          new Path(
              String.join(
                  "/", config.getOutputPath(), datasetId, attempt.toString(), sourceDirectory));
      String targetPrefix = String.join("/", datasetId, attempt.toString(), targetFolder);
      copyDirectory(s3, s3Config.getBucket(), fileSystem, source, targetPrefix);
    } catch (Exception ex) {
      String msg =
          "Failed to copy "
              + sourceDirectory
              + " to S3 for dataset "
              + datasetId
              + " attempt "
              + attempt;
      if (s3Config.isFailOnError()) {
        throw new IllegalStateException(msg, ex);
      }
      log.error(msg, ex);
    }
  }

  private static void copyDirectory(
      S3Client s3, String bucket, FileSystem fileSystem, Path source, String targetPrefix)
      throws IOException {

    if (!fileSystem.exists(source)) {
      log.info("Directory {} does not exist, nothing to copy to S3", source);
      return;
    }

    String sourceRoot = fileSystem.getFileStatus(source).getPath().toUri().getPath();
    long count = 0;
    long bytes = 0;

    RemoteIterator<LocatedFileStatus> files = fileSystem.listFiles(source, true);
    while (files.hasNext()) {
      FileStatus file = files.next();
      String filePath = file.getPath().toUri().getPath();
      String relative = filePath.substring(sourceRoot.length()).replaceFirst("^/", "");
      String key = targetPrefix + "/" + relative;

      try (InputStream in = fileSystem.open(file.getPath())) {
        s3.putObject(
            PutObjectRequest.builder().bucket(bucket).key(key).build(),
            RequestBody.fromInputStream(in, file.getLen()));
      }
      count++;
      bytes += file.getLen();
    }
    log.info(
        "Copied {} files ({} bytes) from {} to s3://{}/{}",
        count,
        bytes,
        source,
        bucket,
        targetPrefix);
  }

  private static S3Client createClient(S3Config s3Config) {
    S3ClientBuilder builder =
        S3Client.builder()
            .httpClientBuilder(UrlConnectionHttpClient.builder())
            .region(Region.of(s3Config.getRegion()))
            .serviceConfiguration(
                S3Configuration.builder()
                    .pathStyleAccessEnabled(s3Config.isPathStyleAccess())
                    .build());

    if (s3Config.getEndpoint() != null && !s3Config.getEndpoint().isEmpty()) {
      builder.endpointOverride(URI.create(s3Config.getEndpoint()));
    }

    if (s3Config.getAccessKey() != null && s3Config.getSecretKey() != null) {
      builder.credentialsProvider(
          StaticCredentialsProvider.create(
              AwsBasicCredentials.create(s3Config.getAccessKey(), s3Config.getSecretKey())));
    } else {
      builder.credentialsProvider(DefaultCredentialsProvider.create());
    }
    return builder.build();
  }
}
