# Spark Connect interpretation

Interprets the occurrences and events of a dataset from verbatim Avro to Parquet, on a Spark Connect server or as a job
submitted to a cluster. The code is the same for any size of dataset. It uses no HBase or key-value stores: lookups go to services running as sidecars of
the executors.

**Status:** the output is the occurrence table and, for an event dataset, the event table, with the same columns as the
`occurrence` and `event` HDFS views written by `spark-jobs`. GBIF IDs of occurrences (`gbifid`) and clustering
(`isincluster`) are not handled, so are null. The JSON for Elasticsearch, including the fields events inherit from their
parents and the metadata derived from their occurrences, is not written.

```
verbatim.avro → occurrences: clean verbatim values, interpret basic fields, dates and extensions → records
  → distinct coordinates + country       → geocode-ws  → join, interpret location → located
  → distinct names + checklist           → matching-ws → join
  → distinct institution + collection    → registry    → join
  → join records, convert to the table   → Parquet
```

Events are interpreted in the same way. Instead of names and collections, they look up the distinct Humboldt extensions,
and join to their parents, one level at a time.

| class | |
|---|---|
| `InterpretJob` | the whole job |
| `Terms` | splits a verbatim record into occurrences (`Occurrence`), interprets their basic fields, dates and extensions, and selects the terms of each lookup |
| `Extensions` | multimedia (from four sources) and DNA |
| `Vocabularies` | downloaded once by the client, and sent to the executors |
| `GeocodeUdf`, `TaxonomyUdf`, `GrscicollUdf` | the lookups, one call per distinct set of terms |
| `LocationUdf` | interprets every record, using the joined geocodes (`Geocodes`) |
| `FlatTable` | converts the interpreted records to a row of the table |
| `EventTerms`, `Event`, `EventTable` | the same as `Terms`, `Occurrence` and `FlatTable`, for events |
| `HumboldtUdf` | interprets a Humboldt extension, with a call for each name in it |
| `Lineage` | finds all the parents of each event |
| `GeocodeClient`, `MatchClient`, `GrscicollClient` | call the services, through `Http` |

## Large datasets

- Nothing is cached in memory. Each step is written to `<output>-stages/`, so an executor that is lost doesn't cause
  lookups to be repeated. It can be deleted after the job, and is overwritten by the next.
- The number of lookup tasks follows the number of distinct lookups: 10,000 per task, or 250 for names as
  matching them is slower, and at least 8 tasks.
- The joins use 4,000 partitions (`--partitions`), and Spark merges small ones. Records without coordinates are spread
  over all partitions, and Spark splits a partition with a very common coordinate or name.
- `LocationUdf` geocodes by itself if a coordinate wasn't looked up. This is rare: `InterpretTest` checks the common
  cases need none.

If an interpreter starts reading a new term, add it to `Terms`. `InterpretTest` fails until you do.

A lookup that fails after retries, or that the service rejects, fails the job. `spark-jobs` instead logs a failed name
or GRSciColl match and records it as no match.

## Run

The same jar runs in two ways. With `--spark=sc://<host>` the client runs on Spark Connect. Without it, the job runs
where it was submitted.

### On a Spark Connect server

Start a server, using Java 17 as this code needs it:

```bash
cd spark-3.5.6-bin-hadoop3
./sbin/start-connect-server.sh --packages org.apache.spark:spark-connect_2.12:3.5.6,org.apache.spark:spark-avro_2.12:3.5.6
```

Build, then run the client. It sends its own jar to the server:

```bash
mvn package -pl gbif/ingestion/spark-connect -am -DskipTests
cd gbif/ingestion/spark-connect/target
java --add-opens=java.base/java.nio=ALL-UNNAMED -cp "$(ls *-shaded.jar):lib/*" \
  org.gbif.pipelines.connect.InterpretJob \
  --spark=sc://localhost \
  --dataset=<dataset key> --attempt=<attempt> \
  --input=<path>/verbatim.avro --output=<path>/interpreted \
  --registry=https://api.gbif.org/v1/ \
  --vocabularies=https://api.gbif.org/v1 \
  --geocode=http://localhost:8080 \
  --match=http://localhost:8090/v2 \
  --grscicoll=https://api.gbif.org/v1 \
  --checklists=<checklist key>,<checklist key> \
  --countryChecklists=<country code>:<checklist key> \
  --classifications=<checklist key>:gbif,<checklist key>:za
```

### As a submitted job

`manifest.yaml` is a Stackable `SparkApplication` for the test cluster, with geocode-ws and matching-ws as sidecars of
the executors. Set the dataset and paths in its `args`, then build, copy the jar to HDFS and (re)apply it with:

```bash
./run.sh
```

`manifest-prod.yaml` and `run-prod.sh` do the same on the production cluster, for iNaturalist.

It needs the Secret `geocode-ws-db`, described in
[spark-reprocess](https://github.com/timrobertson100/spark-reprocess#database-credentials-one-time-per-namespace).
Or submit it to any cluster using Java 17, with the same arguments as above except `--spark`:

```bash
spark-submit --master <master> --packages org.apache.spark:spark-avro_2.12:3.5.6 \
  --class org.gbif.pipelines.connect.InterpretJob spark-connect-*-shaded.jar --dataset=<dataset key> ...
```

The Spark UI describes each job by its step, named as the folders in `<output>-stages/`.

### Arguments

- `--input` and `--output` are read and written by Spark, not by a Spark Connect client.
- `--input` is a file, a folder of files, or a pattern such as `<path>/*.avro`. All must be of one dataset, as every
  record gets the metadata of `--dataset`.
- `--attempt` is only copied to `crawlid`.
- `--vocabularies` is called by the client or driver. The latest releases are used, except for GeoTime and eventType: the
  exports of their releases are not found, so their current drafts are used.
- `--geocode` is called by the executors, so `localhost` means the sidecar. `/geocode/reverse` is added to it. For a
  small test without a sidecar, use `https://api.gbif.org/v1`.
- `--match` works the same way, with `/species/match` added. For a small test use `https://api.gbif.org/v2`.
- `--grscicoll` has `/grscicoll/lookup` added. It is part of the registry, so not a sidecar, but a dataset has few
  distinct institutions and collections.
- `--countryChecklists` (optional, comma separated) are matched as well for records in that country. The service must
  have every checklist listed.
- `--classifications` (optional) adds a column for each checklist, such as `gbif_classification`.
- `--events=<path>` (optional) also writes the event table there.
