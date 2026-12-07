# Phylogenetic trees output

When `phylogenyConfig.enabled` is set, occurrence interpretation builds each phylogenetic tree
published with the dataset (Newick or Nexus, from the registry's
`/v1/experimental/dataset/{datasetKey}/phylogeny`), every node, with the taxonomy of each labelled
node, and writes it as plain files in a `phylogenetics` folder of the attempt, next to
`simple_occurrence` and the rest of the interpretation's output, for the registry to serve. It can
be rerun alone with the `PHYLOGENY` interpret type.

The files are written from the Spark driver through Hadoop's file system, so to HDFS in the
cluster, under the interpretation's `outputPath`. `phylogenyConfig.outputPath` can set another
base, in any Hadoop file system (e.g. `hdfs://ha-nn/phylogeny` or `file:///mnt/phylogeny`), with
the same `{datasetKey}/{attempt}/phylogenetics` layout under it.

## Layout

```
{outputPath}/{datasetKey}/{attempt}/
  simple_occurrence/      and the rest of the interpretation's output
  phylogeny.yml           counts, see Metrics
  phylogenetics/
    _SUCCESS              written once all the files are
    global_tree.nex/      one folder per published tree file
      0.csv               one CSV per tree in the file, named by its position
      1.csv
      metadata.json       status, warnings and counts of the file
```

A CSV is named by the tree's 0-based position in the file, the `index` of the registry's
`/phylogeny` listing, so `…/phylogeny/global_tree.nex/0` and `global_tree.nex/0.csv` are the same
tree. Folder names are the file names with any character other than `A-Za-z0-9._-` replaced by `_`,
made unique with `_2`, `_3`... (`my tree.nex` and `my_tree.nex` become `my_tree.nex` and
`my_tree.nex_2`); the `directory` field of `metadata.json` has it.

Only `phylogenetics` folders are written or deleted, never an attempt folder, which has the rest of
the interpretation's output.

The trees are written to `phylogenetics_tmp` and renamed to `phylogenetics`, with a `_SUCCESS`
file, once all the files are written, so a rerun of an attempt doesn't remove the trees being
served until the new ones are ready. A rerun renames the previous trees to `phylogenetics_old`,
renames the new ones in and then deletes `_old`, so `phylogenetics` is never half deleted (a folder
rename is atomic on HDFS); a run that stops in between is recovered by the next one. The registry
serves the trees of the latest attempt with `phylogenetics/_SUCCESS`.

The trees of older attempts aren't deleted by this step: the registry serves the newest, and the
older attempts are deleted with the rest of their output by the coordinator's cleanup
(`CleanupUtil`, after `deleteAfterDays`). If a run fails, the registry keeps serving the previous
trees. Registry calls are retried on connection errors, responses that can't be parsed, 5xx, 408
and 429 (`gbifApi.retryConfig`, 3 attempts by default); a file that still can't be downloaded
fails the run, so an outage doesn't replace good trees. A file that can't be parsed is written as
not valid.

A run without trees writes no trees and deletes the trees of every attempt of the dataset, so a
dataset that stops publishing its trees doesn't keep serving the old CSVs. When the registry has no
archive of the dataset (404), no trees are written or deleted, so the trees of earlier attempts are
kept. In both cases `phylogeny.yml` is still written, with all counts 0, see [Metrics](#metrics).

Files are parsed as published, without repairs, so a file is valid here when the registry can parse
it too. Trees are named as the registry lists them: the name written in the file, exactly (Nexus
`TREE * UNTITLED` is `* UNTITLED`), or no name for a Newick tree or a Nexus tree without one.
Trees are told apart by their index, so a name can repeat in a file.

## CSV

One row per node, labelled or not, in tree order (preorder), so the whole tree can be drawn from
it.

```
nodeId,parentId,label,nodeType,support,gbifId,scientificName,taxonKey,matchIssues
0,,Felidae,INTERNAL,,,Felidae,9703,
1,0,,INTERNAL,95,,,,
2,1,Puma_concolor,TIP,,1001,"Puma concolor (Linnaeus, 1771)",2435099,
3,1,clade_x,TIP,,,,,TAXON_MATCH_NONE
4,0,,TIP,,,,,
```

- `nodeId`: position of the node in preorder, the root is `0`. `parentId`: empty for the root.
- `label`: empty for an unlabelled node, or when the label is a support value.
- `nodeType`: `TIP` or `INTERNAL`.
- `support`: the label of an internal node when it is a support value rather than a name: numbers,
  `NA`, `-` or `?`, alone or separated by `/` or `|` (`95`, `0.99/100`, `NA/NA`).
- `gbifId`: the occurrence the taxonomy comes from; empty when no occurrence references the node.
- `scientificName`, `taxonKey`, `matchIssues` (`|`-separated): from the default checklist, see
  below. Empty for nodes without a label.

### Taxonomy of a node

Only labelled nodes get a taxonomy, tips and internal nodes alike:

1. **From an occurrence.** The node takes the interpreted taxonomy of the occurrence whose
   Phylogenetic Material Citation row has its label as `phylogeneticTreeTipID`, its file as
   `phylogeneticTreeFileName` and its tree (or no tree) as `phylogeneticTreeName`. Names are
   compared exactly. Rows without `phylogeneticTreeTipID` are read from
   `phylogeneticTreeTipLabel`: it's deprecated, from a draft of the extension, but some datasets
   were published with it and still use it. `gbifId` is that occurrence. If several occurrences reference the node, the
   lowest gbifID is used, and different taxonKeys among them are reported as a conflict.
2. **From the label.** When no occurrence references the node, `gbifId` is empty and the label is
   interpreted as a scientific name and matched against the default checklist, e.g. `Felidae`
   above. If it doesn't match, `matchIssues` says why (`TAXON_MATCH_NONE` for `clade_x`).

Nodes with the same label in a tree get the same taxonomy.

For publishers, `phylogeneticTreeName` is the tree's name as the registry's `/phylogeny` listing
shows it (`name`):

- Leave it empty for a tree without a name, e.g. any Newick tree: an empty `phylogeneticTreeName`
  references every tree of the file. A name can't reference an unnamed tree.
- Write it exactly as listed, including a Nexus `*` (`* UNTITLED`).
- A name repeated in the file references all the trees with that name.

## metadata.json

```json
{
  "datasetKey": "93c64cf4-7ee1-4d7e-97cc-aab0c2d1bf64",
  "attempt": 1,
  "fileName": "example_tree.nex",
  "directory": "example_tree.nex",
  "format": "NEXUS",
  "isValid": true,
  "warnings": [],
  "trees": [
    {
      "index": 0,
      "treeName": "example_tree",
      "csv": "0.csv",
      "tips": 9,
      "internalNodes": 7,
      "matchedByOccurrence": 8,
      "matchedByTaxonomy": 0,
      "unmatched": 1,
      "conflicts": 0
    }
  ],
  "created": "2026-12-01T12:00:00Z"
}
```

- `isValid`: as in the registry's listing; `false` when the file couldn't be parsed (skipped: no
  CSVs, `trees` is empty, `warnings` has the errors). A file the registry lists as not valid isn't
  downloaded, since it parses with the same forester: its `error` is the warning.
- `tips` and `internalNodes` count every node; `matchedByOccurrence`, `matchedByTaxonomy` and
  `unmatched` only the labelled ones.
- `warnings`: parse problems, repeated labels, trees without labelled nodes and conflicts (the
  first 100; the `conflicts` counts are exact). Also `The registry reads the file as valid` when the
  registry lists a file as valid but it can't be parsed here: both use the same parser, so it
  shouldn't happen. Not for a format pipelines doesn't support (phyloXML), which is only
  `Unsupported format`.

## Metrics

`phylogeny.yml` in the interpretation's attempt directory, written on every run that doesn't fail.
All 0 for a dataset without trees, or when the registry has no archive of it (404).
`phylogenyNodesCount` counts every node, the match counts only labelled ones:

```yaml
phylogenyFilesCount: 2
phylogenyInvalidFilesCount: 0
phylogenyTreesCount: 2
phylogenyNodesCount: 19053
phylogenyNodesMatchedByOccurrenceCount: 9100
phylogenyNodesMatchedByTaxonomyCount: 406
phylogenyNodesUnmatchedCount: 24
phylogenyConflictsCount: 2
```
