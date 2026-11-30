# Plan: match phylogenetic tree tips to occurrences (gbif/pipelines#1573)

Extension: https://rs.gbif.org/sandbox/extension/gbif/1.0/phylogenetic_material_citation_2026-10-07.xml
rowType: `http://rs.gbif.org/terms/1.0/PhylogeneticMaterialCitation`

## Goal

Datasets publish a phylogenetic tree (Newick or Nexus) through the registry. The Phylogenetic
Material Citation extension links each occurrence to a tip of that tree. It is only a link:
`phylogeneticTreeTipLabel`, `phylogeneticTreeFileName`, `phylogeneticTreeName`.

After `runTransforms` in `OccurrenceInterpretationPipeline`:

1. fetch the dataset's tree files from the registry;
2. build each tree with the taxonomy of every labelled node (tips and internal nodes, e.g. a clade
   named `Felidae`; support values like `0.95` are skipped):
   - if an occurrence's extension row points to the node, take its interpreted taxonomy, linking
     whenever possible (see "Tip matching rules");
   - otherwise match the node label against the default checklist (`MultiTaxonomyTransform`, as
     the `scientificName` of a record). The label is sent as it is, matching-ws cleans it. If the
     match fails, the label is still the row id, `scientificName` and `taxonKey` are empty and
     `matchIssues` says why (e.g. `TAXON_MATCH_NONE`);
3. the taxonomy has the 3 columns we need:
   - `scientificName`
   - `taxonKey` (the most specific usage key, no higher classification)
   - `matchIssues`
4. write one CSV per tree (node label + node type + the gbifId it was linked to + those 3 columns) and a `metadata.json` per tree
   file, as plain files (local disk or NFS), so a web service can serve them.

Occurrence records are **not** modified. This step only produces the tree enrichment output.

## Assumptions / decisions

- One extension row per occurrence.
- Taxonomy columns come from the occurrence's `MultiTaxonRecord`, from the `TaxonRecord` whose
  `datasetKey == OccurrenceJsonConverter.DEFAULT_TAXONOMY_KEY`:
  - `scientificName` = `usage.name`
  - `taxonKey` = `usage.key`
  - `matchIssues` = `issues.issueList`, joined with `|`
- Extension terms are hardcoded for now (TODO: move to dwc-api).
- Newick/Nexus parsing uses BioJava's build of forester (`org.biojava.thirdparty:forester:1.039`).
  `biojava-phylo` no longer exists in BioJava 7 (its code moved to `biojava-alignment`), and it
  only wrapped forester without adding Newick/Nexus parsing. Forester's `NexusPhylogeniesParser`
  resolves the `TRANSLATE` block, so tips come back with their real labels. The jar only contains
  `org.forester` classes; `openchart` (not in Maven Central, GUI only) is excluded.

## Tip matching rules

An extension row links an occurrence to one node, so there is no ranking. For each labelled node
`T` of tree `N` in file `F`, the occurrences referencing it are those whose extension row has:

- `phylogeneticTreeTipLabel == T`;
- `phylogeneticTreeFileName == F` (the term is required);
- `phylogeneticTreeName` either `N` or empty. An empty tree name links to `T` in every tree of `F`.

File and tree names must match exactly, as published (no case folding, no path stripping:
`trees/cats.nex` or `Cats.NEX` don't match `cats.nex`). A row naming another file or tree, or a
file that doesn't exist, doesn't link: the node gets the taxonomy of its label instead.

- If several occurrences reference the same node, take the one with the lowest gbifID
  (`IdentifierRecord.internalId`, compared as a number), so reruns produce the same CSV. A node
  should be referenced by one occurrence, or by occurrences of the same taxon, so:
  - occurrences with the **same** `taxonKey`: not a conflict, because the CSV row is the same
    whichever we pick. Nothing is recorded.
  - occurrences with **different** `taxonKey`s (a missing one counts as different): a conflict,
    most likely a publisher mistake. Count it in the metadata and the metrics, and add a warning
    with the node, the gbifIDs and their taxonKeys.
- Tree names: Newick files have no tree names, and Nexus trees can be unnamed. Use the parsed name
  when there is one (e.g. `UNTITLED` in the sample file), otherwise `tree{n}` by position in the
  file. The same name is used for matching and for the CSV file name.

## Registry API

- List the dataset's trees:
  `GET {gbifApi}/v1/experimental/dataset/{datasetKey}/phylogeny`

  ```json
  [{"fileName":"global_tree_renamed.nex","size":1173495,"format":"NEXUS","error":"...",
    "trees":[],"treesTruncated":false,"isValid":false}]
  ```

- Download one tree:
  `GET {gbifApi}/v1/experimental/dataset/{datasetKey}/phylogeny/{fileName}`
  e.g. https://api.gbif-test.org/v1/experimental/dataset/3a1ca64a-e5bd-49a1-abe1-9af509c1143d/phylogeny/global_tree_renamed.nex
  (Nexus, about 9.5k tips, labels like `Lamiales_Lamiaceae_Lavandula_angustifolia`)

## Steps

### 1. Hardcoded extension terms

- New `PhylogeneticMaterialCitationTerms` constants class in `sdks/core` with the rowType and the 3
  term URIs: `http://rs.gbif.org/terms/1.0/phylogeneticTreeTipLabel`, `.../phylogeneticTreeFileName`
  and `.../phylogeneticTreeName`.
- `// TODO replace with dwc-api terms`.

### 2. Allow the extension through

`loadExtendedRecords` (`OccurrenceInterpretationPipeline.java:638`) drops any extension not listed
in `extensionsAllowedForVerbatimSet`. Add the rowType to:

- `gbif/ingestion/spark-jobs/pipelines.yaml`
- `gbif/ingestion/spark-jobs/src/test/resources/pipelines_template.yaml`
- `gbif/ingestion/spark-coordinator/src/test/resources/pipelines-configmap-test.yaml`

### 3. Registry client for phylogeny files

- `MetadataService` (`sdks/core/.../ws/metadata/MetadataService.java`) gets two new calls:
  - `@GET("/v1/experimental/dataset/{datasetKey}/phylogeny") Call<List<PhylogenyFile>> getPhylogenyFiles(...)`
  - `@GET("/v1/experimental/dataset/{datasetKey}/phylogeny/{fileName}") @Streaming Call<ResponseBody> getPhylogenyFile(...)`
- New `ws/metadata/response/PhylogenyFile` POJO with `fileName`, `size`, `format`, `error`,
  `trees`, `treesTruncated` and `isValid`.
- `MetadataServiceClient`: `getPhylogenyFiles(datasetKey)` and
  `getPhylogenyFileContent(datasetKey, fileName)`, which reuse `performCall`.
- Skip everything when `config.isBypassRegistry()`.

### 4. Tree reading with BioJava

- Add `org.biojava.thirdparty:forester` (version managed in the root `pom.xml`) to `sdks/core`.
- Supported formats (`NEXUS`, `NEWICK`, named as the registry reports them) are the cases of
  `PhylogeneticTreeReader.createParser`, which returns the configured forester parser. A new format
  (e.g. PhyloXML, which forester also parses) is one new case.
  - The format comes only from the registry's `format` field. There's no content detection: the
    registry already works the format out, and forester's own detection treats anything it doesn't
    recognise as Newick.
  - A missing or unsupported format makes the file `INVALID` with "Unsupported format: X".
  - `TreeParseResult.format` records the format used, for the metadata file.
- New `PhylogeneticTreeReader` in `sdks/core`. It takes the file content and `format`, parses with
  the forester Newick/Nexus parser, and iterates all the nodes of each tree in preorder. It returns
  a `TreeParseResult` with:
  - `nodes`: a `List<TreeNode>` (nested in `TreeParseResult`), where `TreeNode` holds `fileName`,
    `treeName`, `label` and `type` (`TIP` or `INTERNAL`). Unlabelled nodes, and internal nodes
    whose label is a support value (`95`, `0.95`, `1/74`), are skipped;
  - `status`: `VALID`, `REPAIRED` or `INVALID`;
  - `repairsApplied`: the names of the repairs that were applied, e.g. `EXPONENT_UNDERSCORE`;
  - `errors`: the parser error messages, both from the first attempt and, if any, the retry.

  These feed the metadata file in step 5.
- **Invalid files: try to fix, otherwise skip with a warning.**
  - Don't trust the registry's `isValid` flag alone. Always try to parse, and fall back to repairs
    only when parsing fails.
  - Flow: parse → on failure apply the known repairs to the text → parse again → if it still
    fails, return status `INVALID` with no tips, and `log.warn` with the dataset, file name and
    parser error. One bad file must not fail the pipeline or stop the other files.
  - Repairs live in `PhylogeneticTreeReader.repair`, which applies each fix directly (a regex and
    its replacement) and records the name of each fix that changed the content. Each one is
    applied only to branch-length tokens (after `:`) so tip labels aren't touched.
    - Known case: the exponent sign of a branch length was replaced by `_` (`1.884795486e_05`).
      The sample file was written by the R package ape, which writes `e-05` correctly, and is
      named `global_tree_renamed.nex`, so a label-renaming script probably replaced `-` with `_`
      across the file. `(\d)[eE]_(\d)` becomes `$1e-$2`.
    - Candidates if forester rejects them: `NaN` branch lengths (present in the sample file, e.g.
      `9321:NaN`), which can be dropped (`:NaN` → empty) since we don't use lengths.
  - Log at `info` when a file needed repairs, so problems upstream stay visible.
- Unit tests with small Newick and Nexus (`TRANSLATE`, several trees) fixtures, plus repair cases:
  `e_05` fixed and parsed (status `REPAIRED`, repair listed), `NaN` lengths, and an unfixable file
  that returns `INVALID` with its errors and no exception.

### 5. Spark step: `PhylogeneticTreePipeline`

New `PhylogeneticTreePipeline.run(spark, config, datasetKey, attempt)` in `spark-jobs`. It reads
the attempt's interpreted occurrences from `SIMPLE_OCCURRENCE`, so it can also run alone. Trees
are small, so they are downloaded, parsed and built on the driver; Spark is only used to find the
occurrences referencing a node label. The rules are plain Java (`PhylogeneticTreeBuilder` in
`sdks/core`), so they are unit-tested without Spark.

`run` starts from the trees, not from the occurrences: every labelled node gets a row, whether an
occurrence references it or not.

1. **Tree side (driver).**
   - Call `/phylogeny` and download **every** listed file. Parse each one with
     `PhylogeneticTreeReader`. A file that can't be downloaded is treated as `INVALID`
     ("Download failed: ..."). If the dataset has no files, return early so the occurrences are
     not read.
2. **Occurrence side (Spark).** Map the interpreted occurrences (`Dataset<Occurrence>`) to
   `OccurrencePhylogenetic`s (`sdks/core`): `gbifId`, `fileName`, `treeName`, `tipId` and the
   occurrence's taxonomy (`PhylogenyTaxonomy`).
   - The extension row comes from `verbatim` (`ExtendedRecord`), the gbifID from `identifier`
     (`IdentifierRecord.internalId`), the taxonomy from the default-checklist `TaxonRecord` in
     `taxon` (`MultiTaxonRecord`). Occurrences without the extension or a tip id are dropped.
   - A `left_semi` join with the node labels keeps only the occurrences referencing a label in the
     trees, and only those are collected to the driver.
3. **Build the trees (driver)** with `PhylogeneticTreeBuilder.build(nodes,
   matchOccurrencesWithTreeLabels, matchLabel)`, following the tip matching rules. It returns a
   `TaxonomicTree` per tree: its rows (`NodeRow`: label, node type, taxonomy), the counts (by
   occurrence, by taxonomy, unmatched) and the conflicts.
   - `matchOccurrencesWithTreeLabels` is the Spark join of step 2, called once with the distinct
     labels of the nodes. It's a function so `sdks/core` doesn't depend on Spark.
   - `matchLabel` gives the taxonomy of the nodes no occurrence references: the interpretation's
     `MultiTaxonomyTransform`, with the label as `scientificName`; the default checklist's record
     is used. Each distinct label is matched once. It's a parameter so tests don't need the
     matching service.
   - Counts per tree are logged at `info`.
4. **Write (driver, `PhylogenyOutputWriter`).** Plain files written with `java.nio`, not HDFS:
   `outputPath` is a local path, e.g. an NFS mount that a web service also reads, and only the
   driver needs it mounted. The output directory of the attempt
   (`{phylogenyConfig.outputPath}/{datasetKey}/{attempt}`) is deleted first, so a rerun doesn't
   leave files of trees that are gone.
   - TODO: write to a temporary directory and rename it at the end, so the web service never
     reads a half-written attempt.
   - Exactly one CSV per tree, written directly (no Spark `coalesce(1)` and rename), at
     `{datasetKey}/{attempt}/{fileName}/{treeName}.csv`, with a header and the columns
     `label,nodeType,gbifId,scientificName,taxonKey,matchIssues`. `gbifId` is the occurrence the
     taxonomy comes from, empty when it comes from the node label. Values with commas, quotes or newlines are
     quoted (scientific names with authorship contain commas).
   - Every parsed tree gets a CSV and a summary, also a tree with only unlabelled nodes or support
     values: its CSV has only the header, its summary has 0 nodes, and the reader adds the warning
     `Tree 'x' has no labelled nodes, only unlabelled nodes or support values`.
   - File and tree names are made safe as path segments (characters other than
     `A-Za-z0-9._-` become `_`) and unique: `my tree.nex` and `my_tree.nex` would both be
     `my_tree.nex`, so the second one becomes `my_tree.nex_2` (same for the CSVs of a file). Files
     are written in name order, so the names are the same on every run. The `directory` and `csv`
     fields of the metadata have the actual names.
5. **Write the metadata file.** One `metadata.json` per tree file, in the same directory as its
   CSVs: `{phylogenyConfig.outputPath}/{datasetKey}/{attempt}/{fileName}/metadata.json`.
   - Written for every published file, so problems are visible without reading the logs. It is
     also the index of the file's directory for the web service: tree name → CSV name.
   - Written with Jackson from the driver.
   - Content (a `PhylogenyFileMetadata` POJO):

     ```json
     {
       "datasetKey": "3a1ca64a-e5bd-49a1-abe1-9af509c1143d",
       "attempt": 12,
       "fileName": "global_tree_renamed.nex",
       "directory": "global_tree_renamed.nex",
       "format": "NEXUS",
       "status": "REPAIRED",
       "repairsApplied": ["EXPONENT_UNDERSCORE"],
       "warnings": [
         "File was invalid and had to be repaired: failed to parse number from \"1.884795486e_05\""
       ],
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

   - `status`:
     - `VALID`: parsed on the first attempt;
     - `REPAIRED`: invalid, fixed and parsed; `repairsApplied` and a warning with the original
       error are always present;
     - `INVALID`: couldn't be fixed, so it was skipped; there's no CSV, `trees` is empty, and the
       warnings hold the parser errors;
   - `warnings` collects every warning logged for that file (the same messages as `log.warn`), so
     the log and the metadata stay consistent. It includes `TreeParseResult.warnings` from the
     reader, e.g. `Node label 'Puma_concolor' appears 2 times in tree 'tree_a'` (repeated labels
     are kept once, because within a tree a node is identified by its label).

Configuration, following the `DnaConfig` pattern:

- New `PhylogenyConfig` (`sdks/config/.../config/model/PhylogenyConfig.java`, `Serializable`) with:
  - `boolean enabled = false`
  - `String outputPath`: the base path of the output in the local file system (e.g. an NFS
    mount the web service also reads), not HDFS
- `PipelinesConfig`: `private PhylogenyConfig phylogenyConfig = new PhylogenyConfig();`.
- No section in the YAML files of this repo: `dnaConfig` isn't there either, the deployed config
  lives elsewhere. It has to be added there to enable the step.
- If `outputPath` is empty, `PhylogeneticTreePipeline.validateConfig` fails with a clear error. When
  the step is enabled, `runInterpretation` calls it before interpreting anything (like
  `validateDnaConfig` for the DNA taxonomy), so a missing setting doesn't waste a run.
- Skipped when `bypassRegistry` is set (validator).

Wiring in `runInterpretation`: called right after `runTransforms`, guarded by
`config.getPhylogenyConfig().isEnabled()`. `runTransforms` has written `SIMPLE_OCCURRENCE` by
then, and the step only reads it, so its order relative to the outputs doesn't matter.

Errors are handled like in the DNA taxonomy step:

- a problem with one item doesn't fail the step: a file that can't be downloaded or parsed is
  written as `INVALID`, like an occurrence the DNA classifier fails on is kept without it;
- a step-level failure (listing the registry's files after the retries, writing the output) fails
  the interpretation. The registry returns `[]` for a dataset without trees, not 404, so datasets
  without trees don't fail.

Metrics: like the other steps (`taxonomy.yml`, `clustering.yml`, `dna-taxonomy.yml`), the step
writes `phylogeny.yml` with `MetricsUtil.writeMetricsYaml` in the attempt directory
(`{outputPath}/{datasetKey}/{attempt}`, not `phylogenyConfig.outputPath`). It has the counts of
the files and nodes, all 0 for a dataset without trees:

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

The names are constants in `PipelinesVariables.Metrics`.

- New `OccurrenceInterpretType.PHYLOGENY` plus a case in both interpret-type switches to rerun it alone. It runs regardless of `enabled`, as it's asked for explicitly.

### 6. Tests

- `PhylogeneticTreeReaderTest`: Newick, Nexus with `TRANSLATE`, multiple and unnamed trees
  (`tree{n}`), internal node labels and support values, repeated labels, malformed branch lengths
  and unfixable files.
- `MetadataServicePhylogenyTest`: registry client against a mock server, like the other `ws`
  clients.
- `OccurrencePhylogeneticTest`: occurrence with and without the extension, with and without a
  taxon match.
- `PhylogeneticTreeBuilderTest`, the matching rules:
  - file + tree match;
  - file match with an empty tree name (linked in every tree of the file);
  - another tree of the same file, another file or no file name: not linked, the label is matched;
  - an occurrence naming another file is ignored next to one naming the node's file;
  - two occurrences referencing the node with the same taxonKey: no conflict;
  - two occurrences referencing the node with different taxonKeys: lowest gbifID wins, conflict
    counted and warning added;
  - internal nodes;
  - nodes no occurrence references get the taxonomy of their label, matched once per distinct label.
- `PhylogeneticTreePipelineTest`, with a local Spark session, the registry mocked and a fake
  `matchLabel`:
  - exactly one `{treeName}.csv` per tree and a `metadata.json` per published file under
    `{datasetKey}/{attempt}/{fileName}/`, and their content (matched by occurrence, by
    taxonomy, unmatched);
  - an `INVALID` file has a `metadata.json` and no CSV;
  - a tree no occurrence references is still written;
  - nothing is written when the dataset has no trees.
