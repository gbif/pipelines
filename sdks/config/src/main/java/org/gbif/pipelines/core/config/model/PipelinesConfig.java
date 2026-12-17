package org.gbif.pipelines.core.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.Serializable;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.gbif.common.parsers.date.DateComponentOrdering;

@Data
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class PipelinesConfig implements Serializable {

  private static final long serialVersionUID = 8102560635064341713L;

  /** The directory where the input files are located */
  private String inputPath;

  /** The directory where the output files are written to */
  private String outputPath;

  /** NFS mount for dwcdp nfs-to-hdfs */
  private String dwcdpNfsRepository;

  /**
   * When {@code true}, {@code DwcDpVerbatimConverter} additionally computes per-builder join
   * funnels (resolved/ambiguous/unresolved breakdowns for agent, protocol, provenance,
   * geological-context, organism, etc. resolution) and includes them in {@code
   * conversion-report.txt}. Off by default — each funnel is an extra Spark pass over the relevant
   * source table purely for reporting, so this is meant to be switched on for a specific
   * dataset/attempt when investigating a conversion, not left on in normal runs.
   */
  private boolean dwcdpDetailedConversionReport = false;

  /**
   * The directory where the intermediate files & debug outputs are written to as part of the
   * rebuild jobs
   */
  private String rebuildPath;

  private String hdfsSiteConfig = "/etc/hadoop/conf/hdfs-site.xml";

  private String coreSiteConfig = "/etc/hadoop/conf/core-site.xml";

  private String hbaseSiteConfig = "/etc/hadoop/conf/hbase-site.xml";

  private String hiveDB;

  private String hdfsWarehousePath;

  private String hiveMetastoreUris;

  private String zkConnectionString;

  private WsConfig gbifApi;

  private String imageCachePath = "bitmap/bitmap.png";

  private KvConfig nameUsageMatch;

  private ChecklistKvConfig nameUsageMatchingService;

  private KvConfig grscicollLookup;

  private KvConfig geocode;

  private KvConfig locationFeature;

  private ContentConfig content;

  private WsConfig amplification;

  private KeygenConfig keygen;

  private LockConfig indexLock;

  private LockConfig hdfsLock;

  private EsConfig elastic;

  private VocabularyConfig vocabularyConfig = new VocabularyConfig();

  private WsConfig vocabularyService;

  private ClusteringRelationshipConfig clusteringRelationshipConfig;

  private long deleteAfterDays = 7L;

  private long partitionSizeInMB = 256L;

  /**
   * Provide recommended formats to parse ambiguous dates, e.g. 2/3/2008. If the field is empty or
   * invalid, only accepts standard ISO date format. Parsing 2/3/2008 will fail . <code>DMY</code>
   * will parse 2/3/2008 as 2 Mar 2008 <code>MDY</code> will parse 2/3/2008 as 3 Feb 2008
   */
  private List<DateComponentOrdering> defaultDateFormat =
      Arrays.asList(DateComponentOrdering.ISO_FORMATS);

  private Set<String> extensionsAllowedForVerbatimSet;

  private String fragmentsTable;

  private String fragmentHfilePath = "fragment";

  private String fragmentHfileStagingPath = "hfile-staging";

  private StandaloneConfig standalone = new StandaloneConfig();

  /**
   * When true, no calls are made to the GBIF registry pipelines-history service. Used by validator
   * runs, whose datasets are validation UUIDs that are not registered and therefore have no history
   * to track.
   */
  private boolean bypassRegistry = false;

  private AirflowConfig airflowConfig = new AirflowConfig();

  private Map<String, SparkJobConfig> processingConfigs;

  private IndexConfig indexConfig = new IndexConfig();

  private DerivedMetadataConfig derivedMetadataConfig = new DerivedMetadataConfig();

  private DnaConfig dnaConfig = new DnaConfig();

  private PhylogenyConfig phylogenyConfig = new PhylogenyConfig();

  private TableBuildConfig tableBuildConfig = new TableBuildConfig();

  /**
   * Optional S3 bucket that interpreted outputs are copied to on successful completion. When not
   * set (the default), no copy is attempted.
   */
  private S3Config s3Config;

  /**
   * The flat, co-ranged Parquet export written after the JSON and HDFS outputs ({@code
   * parquet_export} and {@code event_parquet_export}). Written by default.
   */
  private ParquetExportConfig parquetExportConfig = new ParquetExportConfig();

  /**
   * GitHub API token, used by the metrics report to read ingestion-management issues without the
   * unauthenticated rate limit (60 requests an hour).
   */
  private String githubToken;
}
