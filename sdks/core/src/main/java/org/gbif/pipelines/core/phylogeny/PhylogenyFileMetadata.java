package org.gbif.pipelines.core.phylogeny;

import com.fasterxml.jackson.annotation.JsonProperty;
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

  private String datasetKey;
  private int attempt;
  private String fileName;

  /**
   * Name of the folder with this metadata and the CSVs: the file name made safe as a path segment,
   * with a number added if another file got the same name, e.g. {@code my_tree.nex_2}
   */
  private String directory;

  private String format;

  /**
   * Whether the file could be parsed, if not it was skipped and the warnings say why. Named as in
   * the registry's phylogeny listing.
   */
  @JsonProperty("isValid")
  private boolean valid;

  @Builder.Default private List<String> warnings = new ArrayList<>();
  @Builder.Default private List<TreeSummary> trees = new ArrayList<>();

  /** ISO-8601 instant */
  private String created;

  @Data
  @Builder
  @NoArgsConstructor
  @AllArgsConstructor
  public static class TreeSummary {
    /** Position of the tree in its file, 0-based, as the registry's index */
    private int index;

    /** Name as the registry lists it, null if the tree has none */
    private String treeName;

    /** Name of the tree's full CSV, gzipped, {@code {index}.csv.gz} */
    private String csv;

    /**
     * Name of the tree's simplified CSV, only the taxonomy, gzipped, {@code
     * {index}_simplified.csv.gz}
     */
    private String simplifiedCsv;

    /** Leaves of the tree */
    private long tips;

    /** Internal nodes of the tree, labelled or not */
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
