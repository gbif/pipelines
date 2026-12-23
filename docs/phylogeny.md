# Phylogenetic trees output

When `phylogenyConfig.enabled` is set, occurrence interpretation builds each phylogenetic tree
published with the dataset (Newick or Nexus, from the registry's
`/v1/experimental/dataset/{datasetKey}/phylogeny`), every node, with the taxonomy of each labelled
node, and writes it as plain files in a `phylogenetics` folder of the dataset, for the registry to
serve. It can also be run alone with the `PHYLOGENY` interpret type, or in a batch.

The files are written from the Spark driver through Hadoop's file system, so to HDFS in the cluster,
under the interpretation's `outputPath`. The folder is the dataset's, not an attempt's: the trees
are kept while attempts come and go, and each run replaces them, whichever attempt it reads the
occurrences from.

## Layout

```
{outputPath}/{datasetKey}/
  {attempt}/              the interpretation's output, simple_occurrence and phylogeny.yml
  phylogenetics/          complete trees, only ever renamed into place
    global_tree.nex/      one folder per published tree file
      0.csv.gz            the full CSV of each tree in the file, named by its position, gzipped
      0_simplified.csv.gz the simplified CSV of the same tree, only the taxonomy, gzipped
      1.csv.gz
      1_simplified.csv.gz
      metadata.json       status, warnings and counts of the file, and the attempt it comes from
```

A CSV is named by the tree's 0-based position in the file, the `index` of the registry's
`/phylogeny` listing, so `…/phylogeny/global_tree.nex/0` and `global_tree.nex/0.csv.gz` are the same
tree. Folder names are the file names with any character other than `A-Za-z0-9._-` replaced by `_`,
made unique with `_2`, `_3`... (`my tree.nex` and `my_tree.nex` become `my_tree.nex` and
`my_tree.nex_2`); the `directory` field of `metadata.json` has it. The registry sends every CSV as
gzip, so trees interpreted before the CSVs were gzipped (a plain `0.csv`, no simplified CSV) must be
rebuilt, e.g. with the [batch](#batch).

The trees are written to `phylogenetics_tmp`, emptied when a run starts, and renamed to
`phylogenetics` once all the files are written, so a run doesn't remove the trees being served until
the new ones are ready. It renames the previous trees to `phylogenetics_old`, renames the new ones
in and then deletes `_old`, so `phylogenetics` is never half deleted (a folder rename is atomic on
HDFS). The registry serves `phylogenetics` whenever it exists: it's only ever complete, so there's
no `_SUCCESS` marker. A `phylogenetics_old` left by a run that stopped in between is deleted by the
next run that completes. Runs of the same dataset mustn't overlap, e.g. a batch and an on-demand
run: they share `phylogenetics_tmp`.

The coordinator's cleanup of old attempts (`CleanupUtil`, after `deleteAfterDays`) deletes the
subfolders of the dataset folder, but leaves every folder whose name starts with `phylogenetics`
alone. If a run fails, the registry keeps serving the previous trees. Registry calls are retried on
connection errors, responses that can't be parsed, 5xx, 408 and 429 (`gbifApi.retryConfig`, 3
attempts by default); a file that still can't be downloaded fails the run, so an outage doesn't
replace good trees. A file that can't be parsed is written as not valid.

A run without trees writes no trees and deletes the dataset's `phylogenetics`, `phylogenetics_tmp`
and `phylogenetics_old` folders, so a dataset that stops publishing its trees doesn't keep serving
the old CSVs. When the registry has no archive of the dataset (404), no trees are written or
deleted, so the previous ones are kept. In both cases `phylogeny.yml` is still written to the
attempt, with all counts 0, see [Metrics](#metrics).

Files are parsed as published, without repairs, so a file is valid here when the registry can parse
it too. Trees are named as the registry lists them: the name written in the file, exactly (Nexus
`TREE * UNTITLED` is `* UNTITLED`), or no name for a Newick tree or a Nexus tree without one. Trees
are told apart by their index, so a name can repeat in a file.

## CSVs

Each tree is written as two gzipped CSVs, with the same rows: one per node, labelled or not, in tree
order (preorder).

### Full CSV

`{index}.csv.gz`, every column, so the whole tree can be drawn from it:

```
nodeId,parentId,label,branchLength,support,gbifId,scientificName,taxonKey,matchIssues
0,,Felidae,,,,Felidae,9703,
1,0,,0.3,95,,,,
2,1,Puma_concolor,0.1,,1001,"Puma concolor (Linnaeus, 1771)",2435099,
3,1,clade_x,0.000018,,,,,
4,0,,0.4,,,,,
```

- `nodeId`: position of the node in preorder, the root is `0`. `parentId`: empty for the root. A tip
  is a node that is no other node's `parentId`.
- `label`: empty for an unlabelled node, or when the label is a support value.
- `branchLength`: length of the branch to the parent, as in the file, written as a plain decimal
  (`0.000018`, never `1.8E-5`). Empty when the file has none, e.g. for the root, a tree without
  lengths or a `NaN`. Negative lengths, e.g. from neighbour joining, are kept, except exactly
  `-1024`, which can't be told apart from forester's "no length".
- `support`: the label of an internal node when it is a support value rather than a name: numbers,
  `NA`, `-` or `?`, alone or separated by `/` or `|` (`95`, `0.99/100`, `NA/NA`).
- `gbifId`: the occurrence the taxonomy comes from; empty when no occurrence references the node.
- `scientificName`, `taxonKey`, `matchIssues` (`|`-separated): from the default checklist, see
  below. Empty for nodes without a label.
- A node with a label or a `gbifId` but no `taxonKey` matched no taxon. `TAXON_MATCH_NONE` isn't
  written, as it can be inferred; the other issues are, e.g. `TAXON_MATCH_HIGHERRANK`.

Forester, the parser, takes the branch lengths of a tree for bootstrap values when every tip has the
same length of 10 or more, e.g. `(A:50,B:50);`, and moves them all to confidences; this can't be
switched off. The lengths are moved back after parsing, so they're written as in the file. The
registry does the same, with a copy of the code.

### Simplified CSV

`{index}_simplified.csv.gz`, only the taxonomy of each node, for clients that read the structure
from the tree file: `nodeId` numbers the file's nodes in preorder, as forester walks them.

```
nodeId,taxonKey,scientificName,gbifId,matchIssues
0,9703,Felidae,,
1,,,,
2,2435099,"Puma concolor (Linnaeus, 1771)",1001,
3,,,,
4,,,,
```

### Served by the registry

`/v1/experimental/dataset/{datasetKey}/phylogeny/{fileName}/{index}/interpreted` serves the
simplified CSV by default, and the full one with `?format=FULL` (`SIMPLIFIED` or `FULL`, in capitals
as the other enum parameters; another value is a 400). Each tree's `interpretedUrl` in the
`/phylogeny` listing is this URL.

The response is a CSV (`Content-Type: text/csv`), sent compressed to reduce the data transferred:
the stored gzipped file is sent as it is, with `Content-Encoding: gzip`, the standard HTTP
compression. Browsers, `fetch()`, Python `requests`, R `httr` and `curl --compressed` ask for gzip
and decompress it themselves, so they read a plain CSV. The API cache (Varnish) decompresses it for
clients that don't ask for gzip, so they get the CSV uncompressed; without the cache in between
they'd get the gzipped bytes. It isn't sent as `application/gzip`: every client would then have to
decompress it explicitly.

For the Open Tree of Life synthetic tree (2.7 million nodes), the full CSV is 89 MB, 16 MB gzipped,
and the simplified one 32 MB, 6 MB gzipped.

The endpoint only produces `text/csv`, so a request that only accepts another type, e.g. `Accept:
application/json`, is a 406. A format the tree has no CSV for is a 404.

### Taxonomy of a node

Only labelled nodes get a taxonomy, tips and internal nodes alike:

1. **From an occurrence.** The node takes the interpreted taxonomy of the occurrence whose
   Phylogenetic Material Citation row has its label as `phylogeneticTreeTipID`, its file as
   `phylogeneticTreeFileName` and its tree (or no tree) as `phylogeneticTreeName`. Names are
   compared exactly. Rows without `phylogeneticTreeTipID` are read from `phylogeneticTreeTipLabel`:
   it's deprecated, from a draft of the extension, but some datasets were published with it and
   still use it. `gbifId` is that occurrence. If several occurrences reference the node, the lowest
   gbifID is used, and different taxonKeys among them are reported as a conflict.
2. **From the label.** When no occurrence references the node, `gbifId` is empty and the label is
   interpreted as a scientific name and matched against the default checklist, e.g. `Felidae` above.
   If it doesn't match, `taxonKey` and `scientificName` are empty (`clade_x`); the CSVs don't write
   `TAXON_MATCH_NONE`, see [Full CSV](#full-csv). Labels are sent as they are, so an identifier that
   is a name in a checklist, e.g. a BOLD BIN (`BOLD:AAY9497`) or a UNITE SH, matches too; an Open
   Tree of Life ID (`ott414964`) doesn't. Each label no occurrence references is a call to the
   matching service, so a tree with millions of such labels takes long, see [Running](#running).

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
      "csv": "0.csv.gz",
      "simplifiedCsv": "0_simplified.csv.gz",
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
- `warnings`: parse problems, repeated labels, trees without labelled nodes and conflicts (the first
  100; the `conflicts` counts are exact). Also `The registry reads the file as valid` when the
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

## Running

A run logs each step, so a slow one shows where it is: the files the registry lists, each download
(with its size) and parse (with its trees and nodes), the labels linked to occurrences and the ones
sent to the matching service, each file written, and the counts when it's done.

The balancer sends a dataset to the standalone or the distributed pipeline by the size of its
`verbatim.avro` (`--switch-file-size-mb`), and a distributed run gets its Spark resources by its
number of records. A tree can be far bigger than its dataset, e.g. the Open Tree of Life synthetic
tree in a dataset of 9,524 records, so a run with only the `PHYLOGENY` interpret type is also sent
to the distributed pipeline when its trees have more labelled nodes than
`--switch-phylogeny-labelled-nodes-number` (100,000 by default), and its resources are chosen by the
larger of its records and its labelled nodes. Labelled nodes are those with a label that isn't a
support value, the ones linked or matched; the registry's listing gives `labelledNodeCount` for each
tree (`nodeCount` from a registry that doesn't). A full interpretation is routed and sized by its
records only, as before. If the registry can't be reached, the run keeps its runner and its
resources by records.

The trees are parsed and their CSVs written on the driver. Each labelled node is linked on the
executors: to the occurrences referencing it, keeping the lowest gbifID and any conflict, or else to
the taxonomy of its label, each distinct label matched once. The links are read back in node order,
a partition at a time, while the CSVs are written: the driver holds the nodes of the trees, not the
occurrences referencing them nor the taxonomy of every node, so its memory doesn't grow with the
records of the dataset. The labelled nodes are handed to Spark through a file written line by line
in `{outputPath}/{datasetKey}/phylogenetics_labels`, deleted at the end of the run, not as a dataset
made from a list on the driver, which copies it into every task. For the Open Tree of Life
synthetic tree, 2.7M nodes, parsing it, linking it and reading its rows ran in a 1 GB heap (measured
outside Spark, with `-Xmx1000m`; 800 MB wasn't enough): the driver needs that on top of Spark's own
memory.

## Batch

`PhylogeneticTreeBatchPipeline` builds the trees of every dataset whose occurrences reference a
tree: the datasets of the Phylogenetic Material Citation verbatim table,
`{hiveDB}.occurrence_ext_gbif_phylogeneticmaterialcitation`. It runs outside the coordinator, with
the usual `--config`:

- For each dataset, the step runs on the latest attempt with `simple_occurrence/_SUCCESS`, and
  writes its `phylogeny.yml` there. Datasets without one are skipped.
- A dataset that fails is logged and the others still run; the counts of built, skipped and failed
  datasets are logged at the end. The keys of the failed datasets are written, one per line, to
  `{rebuildPath}/failed-phylogeny-datasets.txt` in HDFS, like the unsuccessful datasets of the full
  index build (`--failedDumpFilename` to change the name), empty if none failed.
- Unlike a coordinator run, there is no attempt cleanup, pipeline history or message.

Datasets that publish trees without using the extension aren't in the table, so the batch doesn't
build their trees; the `PHYLOGENY` interpret type does. A batch mustn't overlap with an on-demand
run of the same dataset, see [Layout](#layout). The batch runs in its own Spark job, so the routing
by tree size of [Running](#running) doesn't apply to it: give it enough executors for the label
matching and enough driver memory for the biggest tree (about 1 GB for the Open Tree of Life
synthetic tree).
