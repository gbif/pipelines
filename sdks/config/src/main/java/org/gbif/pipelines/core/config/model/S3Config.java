package org.gbif.pipelines.core.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.Serializable;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.ToString;

/**
 * Configuration for copying pipeline outputs to an S3 (or S3-compatible) bucket. Copying is only
 * performed when {@link #enabled} is true and a {@link #bucket} is set.
 */
@Data
@NoArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class S3Config implements Serializable {

  private static final long serialVersionUID = 4392180237465102931L;

  /** Switch to turn the copy of outputs to S3 on or off */
  private boolean enabled = false;

  /** Name of the target bucket */
  private String bucket;

  /** AWS region, e.g. eu-west-1. S3-compatible stores usually accept any value */
  private String region = "us-east-1";

  /** Optional endpoint override for S3-compatible stores (e.g. MinIO, Ceph). */
  private String endpoint;

  /** Use path-style access (bucket in the path), usually required for S3-compatible stores */
  private boolean pathStyleAccess = false;

  /**
   * Static credentials. When not set, the AWS default credentials provider chain is used
   * (environment variables, system properties, profile, instance role, etc.)
   */
  private String accessKey;

  @ToString.Exclude private String secretKey;

  /**
   * When true, a failure copying to S3 fails the pipeline step. When false (the default) the error
   * is logged and the step is still marked as completed.
   */
  private boolean failOnError = false;

  public boolean isConfigured() {
    return enabled && bucket != null && !bucket.isEmpty();
  }
}
