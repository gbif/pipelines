# Phylogenetic trees output

When `phylogenyConfig.enabled` is set, occurrence interpretation builds each phylogenetic tree
published with the dataset (Newick or Nexus, from the registry's
`/v1/experimental/dataset/{datasetKey}/phylogeny`) with the taxonomy of every labelled node, and
writes it as plain files under `phylogenyConfig.outputPath` (a local or NFS path, not HDFS) for a
web service to serve. It can be rerun alone with the `PHYLOGENY` interpret type.

## Layout

```
{phylogenyConfig.outputPath}/{datasetKey}/{attempt}/
  global_tree.nex/      one folder per published tree file
    tree_a.csv          one CSV per tree in the file
    tree_b.csv
    metadata.json       status, warnings and counts of the file
```

Folder and CSV names are the file and tree names with any character other than `A-Za-z0-9._-`
replaced by `_`, made unique with `_2`, `_3`... (`my tree.nex` and `my_tree.nex` become
`my_tree.nex` and `my_tree.nex_2`). Unnamed trees are `tree{n}` by position in the file. Use the
`directory` and `csv` fields of `metadata.json` to find them. The attempt folder is replaced on
every run.

## CSV

One row per labelled node, in tree order (preorder). Support values aren't nodes.

```
label,nodeType,gbifId,scientificName,taxonKey,matchIssues
Felidae,INTERNAL,,Felidae,9703,
Puma_concolor,TIP,1001,"Puma concolor (Linnaeus, 1771)",2435099,
clade_x,TIP,,,,TAXON_MATCH_NONE
```

- `nodeType`: `TIP` or `INTERNAL` (a labelled clade).
- `gbifId`: the occurrence the taxonomy comes from; empty when it comes from the label.
- `scientificName`, `taxonKey`, `matchIssues` (`|`-separated): from the default checklist.

A node takes the taxonomy of the occurrence whose Phylogenetic Material Citation row has its label
as `phylogeneticTreeTipLabel`, its file as `phylogeneticTreeFileName` and its tree (or no tree) as
`phylogeneticTreeName`. Names are compared exactly. If several occurrences reference the node, the
lowest gbifID is used, and different taxonKeys among them are reported as a conflict. A node no
occurrence references gets its label matched as a scientific name.

## metadata.json

```json
{
  "datasetKey": "3a1ca64a-e5bd-49a1-abe1-9af509c1143d",
  "attempt": 12,
  "fileName": "global_tree_renamed.nex",
  "directory": "global_tree_renamed.nex",
  "format": "NEXUS",
  "status": "REPAIRED",
  "repairsApplied": ["EXPONENT_UNDERSCORE"],
  "warnings": ["File was invalid and had to be repaired: ..."],
  "trees": [
    {
      "treeName": "UNTITLED",
      "csv": "UNTITLED.csv",
      "tips": 9524,
      "internalNodes": 0,
      "matchedByOccurrence": 9100,
      "matchedByTaxonomy": 400,
      "unmatched": 24,
      "conflicts": 2
    }
  ],
  "created": "2026-11-12T10:00:00Z"
}
```

- `status`: `VALID`, `REPAIRED` (parsed after fixing known problems, listed in `repairsApplied`)
  or `INVALID` (skipped: no CSVs, `trees` is empty, `warnings` has the errors).
- `warnings`: parse problems, repeated labels, trees without labelled nodes and conflicts (the
  first 100; the `conflicts` counts are exact).

## Metrics

`phylogeny.yml` in the interpretation's attempt directory, all 0 for a dataset without trees:

```yaml
phylogenyFilesCount: 2
phylogenyRepairedFilesCount: 1
phylogenyInvalidFilesCount: 0
phylogenyTreesCount: 2
phylogenyNodesCount: 9530
phylogenyNodesMatchedByOccurrenceCount: 9100
phylogenyNodesMatchedByTaxonomyCount: 406
phylogenyNodesUnmatchedCount: 24
phylogenyConflictsCount: 2
```
