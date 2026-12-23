# Spark Connect interpretation

Interprets the occurrences of a dataset from verbatim Avro to Parquet, on a Spark Connect server. The code is the same
for any size of dataset. It uses no HBase or key-value stores: lookups go to services running as sidecars of the
executors.

**Status:** occurrences only, not events: basic fields, dates, extensions, location, taxonomy and GRSciColl. GBIF IDs are
not handled. The output has one row per occurrence: its `id`, and a JSON record in each of `basic`, `temporal`,
`multimedia`, `dnaDerivedData`, `location`, `taxon` and `grscicoll`, as in the columns written by `spark-jobs`.
`grscicoll` leaves out the ID, and is null if the record has no institution or collection.

```
verbatim.avro → occurrences, interpret basic fields, dates and extensions → records
  → distinct coordinates + country → geocode-ws  → geocodes ┐
  → join geocodes, interpret location ──────────────────────┴→ located
  → distinct names + checklist     → matching-ws → taxa     → join taxa
  → distinct institution + collection → registry → grscicoll → join grscicoll → Parquet
```

| class | |
|---|---|
| `InterpretJob` | the whole job |
| `Terms` | splits a verbatim record into occurrences (`Occurrence`), interprets their basic fields, dates and extensions, and selects the terms of each lookup |
| `Extensions` | multimedia (from four sources) and DNA |
| `Vocabularies` | downloaded once by the client, and sent to the executors |
| `GeocodeUdf`, `TaxonomyUdf`, `GrscicollUdf` | the lookups, one call per distinct set of terms |
| `LocationUdf` | interprets every record, using the joined geocodes (`Geocodes`) |
| `WithIdUdf` | sets the record's IDs |
| `GeocodeClient`, `MatchClient`, `GrscicollClient` | call the services, through `Http` |

## Large datasets

- Nothing is cached in memory. Each step is written to `<output>-stages/`, so an executor that is lost doesn't cause
  lookups to be repeated. It can be deleted after the job, and is overwritten by the next.
- The number of lookup tasks follows the number of distinct lookups: 10,000 per task, and at least 8 tasks.
- The joins use 4,000 partitions (`--partitions`), and Spark merges small ones. Records without coordinates are spread
  over all partitions, and Spark splits a partition with a very common coordinate or name.
- `LocationUdf` geocodes by itself if a coordinate wasn't looked up. This is rare: `InterpretTest` checks the common
  cases need none.

If an interpreter starts reading a new term, add it to `Terms`. `InterpretTest` fails until you do.

A lookup that fails after retries, or that the service rejects, fails the job. `spark-jobs` instead logs a failed name
or GRSciColl match and records it as no match.

## Run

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
  --match=http://localhost:8090 \
  --grscicoll=https://api.gbif.org/v1 \
  --checklists=<checklist key>,<checklist key> \
  --countryChecklists=<country code>:<checklist key>
```

- `--input` and `--output` are read and written by the server, not the client.
- `--vocabularies` is called by the client. The latest releases are used, except for GeoTime: the export of its release
  is not found, so its current draft is used.
- `--geocode` is called by the executors, so `localhost` means the sidecar. `/geocode/reverse` is added to it. For a
  small test without a sidecar, use `https://api.gbif.org/v1`.
- `--match` works the same way, with `/species/match` added. For a small test use `https://api.gbif.org/v2`.
- `--grscicoll` has `/grscicoll/lookup` added. It is part of the registry, so not a sidecar, but a dataset has few
  distinct institutions and collections.
- `--countryChecklists` (optional, comma separated) are matched as well for records in that country. The service must
  have every checklist listed.
