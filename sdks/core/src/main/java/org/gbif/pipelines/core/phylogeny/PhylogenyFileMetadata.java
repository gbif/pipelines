package org.gbif.pipelines.core.phylogeny;

import java.util.ArrayList;
import java.util.List;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Content of the metadata.json written next to the CSVs of a phylogenetic tree file, so problems
 * with the file are visible without reading the logs.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PhylogenyFileMetadata {

  public enum Status {
    /** Parsed on the first attempt */
    VALID,
    /** Invalid, but parsed after repairing it */
    REPAIRED,
    /** Couldn't be downloaded, parsed or repaired, so it was skipped */
    INVALID
  }

  private String datasetKey;
  private int attempt;
  private String fileName;

  /**
   * Name of the folder with this metadata and the CSVs: the file name made safe as a path segment,
   * with a number added if another file got the same name, e.g. {@code my_tree.nex_2}
   */
  private String directory;

  private String format;
  private Status status;
  @Builder.Default private List<String> repairsApplied = new ArrayList<>();
  @Builder.Default private List<String> warnings = new ArrayList<>();
  @Builder.Default private List<TreeSummary> trees = new ArrayList<>();

  /** ISO-8601 instant */
  private String created;

  @Data
  @Builder
  @NoArgsConstructor
  @AllArgsConstructor
  public static class TreeSummary {
    private String treeName;
    private String csv;

    /** Labelled leaves of the tree */
    private long tips;

    /** Labelled internal nodes of the tree, support values aren't counted */
    private long internalNodes;

    /** Nodes referenced by an occurrence, with the taxonomy of the occurrence */
    private long matchedByOccurrence;

    /** Nodes not linked to any occurrence, whose label matched a taxon */
    private long matchedByTaxonomy;

    /** Nodes not linked to any occurrence, whose label didn't match any taxon */
    private long unmatched;

    private long conflicts;
  }
}
