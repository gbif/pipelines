# Spark Connect interpretation

Interprets the occurrences of a dataset from verbatim Avro to Parquet, on a Spark Connect server. The code is the same
for any size of dataset. It uses no HBase or key-value stores: lookups go to services running as sidecars of the
executors.

**Status:** location only. The output has one row per occurrence: `id` and `location` (the `LocationRecord` JSON, as
in the `location` column written by `spark-jobs`). GBIF IDs are not handled.

```
verbatim.avro → occurrences → distinct location terms → interpret (geocode-ws) → join back → Parquet
```

| class | |
|---|---|
| `InterpretJob` | the whole job |
| `LocationUdf` | runs `LocationInterpreter` from `sdks/core` on the location terms |
| `WithIdUdf` | sets the record's ID on the shared result |
| `GeocodeClient` | calls geocode-ws |

If an interpreter starts reading a new term, add it to `LocationUdf.TERMS`. `LocationUdfTest` fails until you do.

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
  --geocode=http://localhost:8080
```

- `--input` and `--output` are read and written by the server, not the client.
- `--geocode` is called by the executors, so `localhost` means the sidecar. `/geocode/reverse` is added to it. For a
  small test without a sidecar, use `https://api.gbif.org/v1`.
- `--lookupTasks` (default 200) is the number of tasks interpreting distinct locations. Each makes one request at a time.
