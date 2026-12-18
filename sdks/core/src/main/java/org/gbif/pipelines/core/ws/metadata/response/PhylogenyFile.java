package org.gbif.pipelines.core.ws.metadata.response;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.io.Serial;
import java.io.Serializable;
import java.util.List;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

/** A phylogenetic tree file published with a dataset, as listed by the registry. */
@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class PhylogenyFile implements Serializable {

  @Serial private static final long serialVersionUID = 4520671538102733514L;

  private String fileName;
  private Long size;

  /** NEWICK or NEXUS */
  private String format;

  /** Parsing error reported by the registry, if any */
  private String error;

  private boolean treesTruncated;

  @JsonProperty("isValid")
  private boolean valid;

  /** Summaries of the trees, at most the registry's maximum per file, see treesTruncated */
  private List<Tree> trees;

  /** The summary of a tree, only the fields used */
  @Getter
  @Setter
  @Builder
  @NoArgsConstructor
  @AllArgsConstructor
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static class Tree implements Serializable {

    @Serial private static final long serialVersionUID = -6129743512039486127L;

    /** Tips and internal nodes */
    private Integer nodeCount;

    /**
     * Nodes with a label that names them, not a support value: the labels the trees step links to
     * occurrences or matches. Null from a registry that doesn't report it yet.
     */
    private Integer labelledNodeCount;

    /** The labelled nodes, or all the nodes if the registry doesn't report them, an upper bound */
    public Integer labelledOrAllNodeCount() {
      return labelledNodeCount != null ? labelledNodeCount : nodeCount;
    }
  }
}
