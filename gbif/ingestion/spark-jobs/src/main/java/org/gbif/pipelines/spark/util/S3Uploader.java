package org.gbif.pipelines.spark.util;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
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
import software.amazon.awssdk.services.s3.model.Delete;
import software.amazon.awssdk.services.s3.model.DeleteObjectsRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Object;

/**
 * Uploads directories from a Hadoop filesystem to an S3 (or S3-compatible) bucket.
 *
 * <p>Pipeline outputs are copied using the layout
 *
 * <pre>
 *   &lt;datasetUUID&gt;/&lt;attempt&gt;/Occurrence/...                    (occurrence pipelines)
 *   &lt;datasetUUID&gt;/&lt;attempt&gt;/country_splits/Occurrence/US/...  (large occurrence datasets)
 *   &lt;datasetUUID&gt;/&lt;attempt&gt;/Event/...                         (event pipelines)
 * </pre>
 *
 * Datasets with country splits still upload the complete {@code Occurrence}.
 */
@Slf4j
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public class S3Uploader {

  /** S3 folder name for simple occurrence output */
  public static final String OCCURRENCE_FOLDER = "Occurrence";

  /** S3 folder name for simple event output */
  public static final String EVENT_FOLDER = "Event";

  /** S3 folder name for the country splits of simple occurrence output */
  public static final String COUNTRY_SPLITS_FOLDER = "country_splits/" + OCCURRENCE_FOLDER;

  /** Maximum number of keys S3 accepts in a single DeleteObjects request */
  private static final int DELETE_BATCH_SIZE = 1000;

  /** @return true if an S3 configuration with a bucket is present */
  public static boolean isConfigured(PipelinesConfig config) {
    return config.getS3Config() != null && config.getS3Config().isConfigured();
  }

  /**
   * Copies the complete simple occurrence output for the given dataset attempt to {@code
   * <datasetUUID>/<attempt>/Occurrence} in the configured bucket and, if the attempt has country
   * splits, those to {@code <datasetUUID>/<attempt>/country_splits/Occurrence}. Does nothing if S3
   * is not configured; source directories that don't exist are skipped.
   */
  public static void copyOccurrenceToS3(
      PipelinesConfig config, FileSystem fileSystem, String datasetId, Integer attempt) {
    Map<String, String> directories = new LinkedHashMap<>();
    directories.put(Directories.SIMPLE_OCCURRENCE, OCCURRENCE_FOLDER);
    directories.put(Directories.COUNTRY_SPLITS_OCCURRENCE, COUNTRY_SPLITS_FOLDER);
    copyOutputToS3(config, fileSystem, datasetId, attempt, directories);
  }

  /**
   * Copies the simple event output for the given dataset attempt to {@code
   * <datasetUUID>/<attempt>/Event} in the configured bucket. Does nothing if S3 is not configured
   * or the source directory doesn't exist.
   */
  public static void copyEventToS3(
      PipelinesConfig config, FileSystem fileSystem, String datasetId, Integer attempt) {
    copyOutputToS3(
        config, fileSystem, datasetId, attempt, Map.of(Directories.SIMPLE_EVENT, EVENT_FOLDER));
  }

  /**
   * Copies each source directory (relative to the attempt directory) to its folder under {@code
   * <datasetUUID>/<attempt>}. A failing copy doesn't stop the others; it fails the step only with
   * {@code failOnError}.
   */
  private static void copyOutputToS3(
      PipelinesConfig config,
      FileSystem fileSystem,
      String datasetId,
      Integer attempt,
      Map<String, String> directories) {

    if (!isConfigured(config)) {
      log.debug("S3 copy not configured, skipping for dataset {}", datasetId);
      return;
    }

    S3Config s3Config = config.getS3Config();
    List<String> failed = new ArrayList<>();
    Exception firstError = null;
    try (S3Client s3 = createClient(s3Config)) {
      for (Map.Entry<String, String> directory : directories.entrySet()) {
        Path source =
            new Path(
                String.join(
                    "/",
                    config.getOutputPath(),
                    datasetId,
                    attempt.toString(),
                    directory.getKey()));
        String targetPrefix = String.join("/", datasetId, attempt.toString(), directory.getValue());
        try {
          copyDirectory(s3, s3Config.getBucket(), fileSystem, source, targetPrefix);
        } catch (Exception ex) {
          log.error(
              "Failed to copy {} to s3://{}/{}", source, s3Config.getBucket(), targetPrefix, ex);
          failed.add(directory.getKey());
          firstError = firstError == null ? ex : firstError;
        }
      }
    } catch (Exception ex) {
      failed.add("S3 client");
      firstError = firstError == null ? ex : firstError;
    }

    if (!failed.isEmpty()) {
      String msg =
          "Failed to copy "
              + String.join(", ", failed)
              + " to S3 for dataset "
              + datasetId
              + " attempt "
              + attempt;
      if (s3Config.isFailOnError()) {
        throw new IllegalStateException(msg, firstError);
      }
      log.error(msg, firstError);
    }
  }

  /** Creates a client for the configured bucket. Callers must close it. */
  public static S3Client createClient(S3Config s3Config) {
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

  /**
   * Uploads every file under {@code source} to {@code <targetPrefix>/<relative path>} in the
   * bucket. Anything already under {@code <targetPrefix>/} is deleted first, so the target only
   * holds the files from this upload. Does nothing (and deletes nothing) if the source doesn't
   * exist.
   *
   * @return the number of files uploaded
   */
  public static long copyDirectory(
      S3Client s3, String bucket, FileSystem fileSystem, Path source, String targetPrefix)
      throws IOException {

    if (!fileSystem.exists(source)) {
      log.info("Directory {} does not exist, nothing to copy to S3", source);
      return 0;
    }

    deletePrefix(s3, bucket, targetPrefix);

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
    return count;
  }

  /**
   * Deletes every object under {@code <prefix>/} in the bucket. The trailing slash is added if
   * missing so that, e.g., {@code .../Occurrence} doesn't also match {@code .../OccurrenceOld}.
   *
   * @return the number of objects deleted
   */
  public static long deletePrefix(S3Client s3, String bucket, String prefix) {
    String dirPrefix = prefix.endsWith("/") ? prefix : prefix + "/";
    if (dirPrefix.equals("/")) {
      throw new IllegalArgumentException("Refusing to delete the whole bucket " + bucket);
    }

    ListObjectsV2Request listRequest =
        ListObjectsV2Request.builder().bucket(bucket).prefix(dirPrefix).build();

    long deleted = 0;
    List<ObjectIdentifier> batch = new ArrayList<>(DELETE_BATCH_SIZE);
    for (S3Object object : s3.listObjectsV2Paginator(listRequest).contents()) {
      batch.add(ObjectIdentifier.builder().key(object.key()).build());
      if (batch.size() == DELETE_BATCH_SIZE) {
        deleted += deleteBatch(s3, bucket, batch);
        batch.clear();
      }
    }
    if (!batch.isEmpty()) {
      deleted += deleteBatch(s3, bucket, batch);
    }

    if (deleted > 0) {
      log.info("Deleted {} existing objects under s3://{}/{}", deleted, bucket, dirPrefix);
    }
    return deleted;
  }

  private static int deleteBatch(S3Client s3, String bucket, List<ObjectIdentifier> keys) {
    DeleteObjectsResponse response =
        s3.deleteObjects(
            DeleteObjectsRequest.builder()
                .bucket(bucket)
                .delete(Delete.builder().objects(keys).quiet(true).build())
                .build());
    if (response.hasErrors() && !response.errors().isEmpty()) {
      throw new IllegalStateException(
          "Failed to delete "
              + response.errors().size()
              + " objects from s3://"
              + bucket
              + ", first error: "
              + response.errors().get(0).key()
              + " - "
              + response.errors().get(0).message());
    }
    return keys.size();
  }
}
