#!/usr/bin/env python3
"""End-to-end test of the HBase records tables on lab, with one dataset registered for the test.

Needs kubectl (--context, default test, with access to --namespace and --hbase-namespace, default
lab and test) and Python 3 (stdlib only; with pyarrow installed, the keys in the manifests are
counted too).

Occurrences are tested by default. With --type event (before the command) an event-core dataset
(SAMPLING_EVENT) is tested instead, against the event table, manifests and index. Its archives
are event-v1.zip, event-v2.zip, event-v3.zip, its state records_test_event.state, and v3
changes the locality of the events instead of the individualCount:

       python3 gbif/ingestion/spark-jobs/scripts/records_test.py --type event build --records 100
       python3 gbif/ingestion/spark-jobs/scripts/records_test.py --type event run --records 100 ...

The HBase table (recordsTableConfig.occurrenceTable / eventTable), the manifest directory
(recordsTableConfig.manifestPath), the HFile directory and outputPath are read from the
pipelines-spark-yaml config map, so the test checks the tables the indexing actually writes.

  1. Build the archives of N records and upload them where the lab crawler can download them,
     <archives-url>/v1.zip, v2.zip, v3.zip:

       python3 gbif/ingestion/spark-jobs/scripts/records_test.py build --records 100       # Puts
       python3 gbif/ingestion/spark-jobs/scripts/records_test.py build --records 200000    # HFiles bulk load (> bulkLoadIfRecordsMoreThan)

  2. Register the dataset and run the loads, checking the index, HBase and the manifests after each:

       export GBIF_USER=... GBIF_PASSWORD=...
       python3 gbif/ingestion/spark-jobs/scripts/records_test.py run --records 200000 --org <publishingOrganizationKey> \
           --installation <installationKey> --archives-url https://example.org/records-test

     With R = N / 5:
     v1  test-1..N                 first load: N rows, a current manifest only
     v2  test-(R+1)..(N+R)         test-1..R deleted from HBase, test-(N+1)..(N+R) added
     v3  same ids, count=5         same keys, rows rewritten by the new attempt, nothing deleted

     Every record is checked through the index count and the manifest key count (pyarrow), and a
     sample of records (all of them for small datasets) row by row in HBase: present with the
     attempt of the load, or deleted. The runner of each step (STANDALONE/DISTRIBUTED) and whether
     the load was bulk loaded are printed.

     The dataset key is kept in records_test.state (next to the script), a second `run` continues with the same
     dataset (--from-step 2 to start from v2). Use a new state file (--state) per dataset size.

     The crawler downloads with If-Modified-Since the last crawl: an archive whose Last-Modified
     is older is NOT_MODIFIED, even under a new URL. Touch each archive before its crawl with
     --before-crawl, or the script waits for you to touch it:

       --before-crawl "ssh labs.gbif.org touch public_html/test-archives/{file}"

     After each load the Elasticsearch documents are checked against indexConfig.sourceEnabled of
     the pipelines-spark-yaml config map: with true the documents keep verbatim in their _source,
     with false verbatim/multimediaItems aren't sent, and an index of the dataset alone (larger
     than bigIndexIfRecordsMoreThan) is created with the _source disabled. The default index keeps
     the mappings it was created with. Elasticsearch is read at the first esHosts of the config
     map, or --es-url.

  3. To test both settings, run the loads with indexConfig.sourceEnabled: true (the default), then
     set it to false in the pipelines-spark-yaml config map, restart the indexing services so they
     read it (DISTRIBUTED Spark jobs read the config map when they start) and crawl v3 again:

       python3 gbif/ingestion/spark-jobs/scripts/records_test.py run --records 200000 --from-step 3 ...

     Build the dataset larger than bigIndexIfRecordsMoreThan to have an index of its own, created
     with the new setting; in the default index only the fields sent are checked. `source` checks
     the documents of the dataset at any time, without crawling:

       python3 gbif/ingestion/spark-jobs/scripts/records_test.py source

  4. Delete the dataset in the registry and check its rows and manifests are removed:

       python3 gbif/ingestion/spark-jobs/scripts/records_test.py delete

  status prints the current state of the dataset at any time:

       python3 gbif/ingestion/spark-jobs/scripts/records_test.py status

HDFS is read through HttpFS (<namespace>/svc/httpfs-nodeport, port-forwarded), HBase with the hbase shell
of <hbase-namespace>/gbif-hbase-master-default-0 (kubectl exec). Nothing is written to HDFS or HBase.
"""
import argparse
import atexit
import base64
import io
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from datetime import datetime
from email.utils import parsedate_to_datetime

API = "https://api.gbif-lab.org/v1"
HTTPFS_PORT = 14000
HBASE_POD = "gbif-hbase-master-default-0"
# the archives and the state are next to the script
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
ARCHIVES_DIR = os.path.join(SCRIPT_DIR, "records-test-archives")
# kubectl context and namespaces, set with --context, --namespace and --hbase-namespace: lab is in
# the test cluster whatever the current context is, the HBase master isn't in lab but in test
CONTEXT = "test"
NAMESPACE = "lab"
HBASE_NAMESPACE = "test"


def kubectl(namespace, *args):
    return ["kubectl", "--context", CONTEXT, "-n", namespace, *args]


class RecordType:
    """What differs between the occurrence and the event tests"""

    def __init__(self, name, dataset_type, row_type, core_file, fields, row, varied, table_key,
                 alias_key, default_alias, id_field, index_step, unindexed, archive_prefix, state_name):
        self.name = name  # manifest directory and records-<name> working directory
        self.dataset_type = dataset_type
        self.row_type = row_type
        self.core_file = core_file
        self.fields = fields  # (term namespace, term) of the core columns, the first is the id
        self.row = row  # (id, count) -> the values of a core row
        self.varied = varied  # count -> regex matching the changed value in d:interpreted
        self.table_key = table_key  # key of the table in recordsTableConfig
        self.alias_key = alias_key
        self.default_alias = default_alias
        self.id_field = id_field  # document field holding the occurrenceID / eventID
        self.index_step = index_step
        self.unindexed = unindexed  # document fields mapped with "enabled": false
        self.archive_prefix = archive_prefix
        self.state_name = state_name


DWC = "http://rs.tdwg.org/dwc/terms"


def _coordinates(i):
    # within Denmark, varied so records aren't identical
    return f"{55 + (i % 10000) / 10000:.4f}", f"{9 + (i % 30000) / 10000:.4f}"


TYPES = {
    "occurrence": RecordType(
        name="occurrence",
        dataset_type="OCCURRENCE",
        row_type="Occurrence",
        core_file="occurrence.txt",
        fields=["occurrenceID", "basisOfRecord", "scientificName", "eventDate", "decimalLatitude",
                "decimalLongitude", "countryCode", "individualCount"],
        row=lambda i, count: [f"test-{i}", "HUMAN_OBSERVATION", "Puma concolor",
                              f"2020-01-{i % 28 + 1:02d}", *_coordinates(i), "DK", str(count)],
        varied=lambda count: rf"individualCount\W+{count}\b",
        table_key="occurrenceTable",
        alias_key="occurrenceAlias",
        default_alias="occurrence",
        id_field="occurrenceID",
        index_step="INTERPRETED_TO_INDEX",
        unindexed=["verbatim", "multimediaItems"],
        archive_prefix="",
        state_name="records_test.state",
    ),
    "event": RecordType(
        name="event",
        dataset_type="SAMPLING_EVENT",
        row_type="Event",
        core_file="event.txt",
        fields=["eventID", "eventDate", "samplingProtocol", "decimalLatitude", "decimalLongitude",
                "countryCode", "locality"],
        row=lambda i, count: [f"test-{i}", f"2020-01-{i % 28 + 1:02d}", "Visual survey",
                              *_coordinates(i), "DK", f"plot-{count}"],
        varied=lambda count: rf"locality\W+plot-{count}\b",
        table_key="eventTable",
        alias_key="eventAlias",
        default_alias="event",
        id_field="event.eventID",
        index_step="EVENTS_INTERPRETED_TO_INDEX",
        unindexed=["verbatim", "event.multimediaItems"],
        archive_prefix="event-",
        state_name="records_test_event.state",
    ),
}
record_type = TYPES["occurrence"]

# documents checked in Elasticsearch per load
ES_SAMPLE_SIZE = 5

# records checked row by row in HBase, per group (loaded, added, removed)
SAMPLE_SIZE = 300
LOOKUP_BATCH = 100

POLL_SECONDS = 30

state_file = os.path.join(SCRIPT_DIR, "records_test.state")
es_url_override = None


def log(msg):
    print(f"[{datetime.now():%H:%M:%S}] {msg}", flush=True)


def fail(msg):
    log(f"FAIL: {msg}")
    sys.exit(1)


# ---------------------------------------------------------------------------- versions

def versions(records):
    """version -> (first id, last id, individualCount)"""
    removed = max(1, records // 5)
    return {
        1: (1, records, 1),
        2: (removed + 1, records + removed, 1),
        3: (removed + 1, records + removed, 5),
    }


def id_range(records, version):
    first, last, _ = versions(records)[version]
    return range(first, last + 1)


def sample(ids):
    """Evenly spread sample of the ids, with the first and the last"""
    ids = list(ids)
    if len(ids) <= SAMPLE_SIZE:
        return ids
    step = len(ids) / (SAMPLE_SIZE - 1)
    return sorted({ids[min(int(i * step), len(ids) - 1)] for i in range(SAMPLE_SIZE)} | {ids[-1]})


def record_id(i):
    """occurrenceID or eventID of the i-th record"""
    return f"test-{i}"


# ---------------------------------------------------------------------------- archives

def meta_xml():
    fields = "\n".join(
        f'    <field index="{i}" term="{DWC}/{term}"/>' for i, term in enumerate(record_type.fields)
    )
    return f"""<archive xmlns="http://rs.tdwg.org/dwc/text/" metadata="eml.xml">
  <core encoding="UTF-8" fieldsTerminatedBy="\\t" linesTerminatedBy="\\n" fieldsEnclosedBy=""
        ignoreHeaderLines="1" rowType="{DWC}/{record_type.row_type}">
    <files><location>{record_type.core_file}</location></files>
    <id index="0"/>
{fields}
  </core>
</archive>
"""


def archive_name(version):
    return f"{record_type.archive_prefix}v{version}.zip"

EML = """<?xml version="1.0" encoding="UTF-8"?>
<eml:eml xmlns:eml="eml://ecoinformatics.org/eml-2.1.1" packageId="records-test" system="http://gbif.org">
  <dataset><title>HBase records test</title>
    <creator><individualName><surName>Test</surName></individualName></creator>
    <contact><individualName><surName>Test</surName></individualName></contact>
  </dataset>
</eml:eml>
"""


def build_archives(records):
    os.makedirs(ARCHIVES_DIR, exist_ok=True)
    for version, (first, last, count) in versions(records).items():
        path = os.path.join(ARCHIVES_DIR, archive_name(version))
        with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
            z.writestr("meta.xml", meta_xml())
            z.writestr("eml.xml", EML)
            with z.open(record_type.core_file, "w", force_zip64=True) as f:
                f.write(("\t".join(record_type.fields) + "\n").encode())
                for i in range(first, last + 1):
                    f.write(("\t".join(record_type.row(i, count)) + "\n").encode())
        size = os.path.getsize(path) / 1024 / 1024
        log(f"{path}: {record_type.name} test-{first}..test-{last} ({last - first + 1} records, "
            f"{record_type.fields[-1]}={record_type.row(first, count)[-1]}, {size:.1f} MB)")
    log(f"Upload {ARCHIVES_DIR}/{archive_name('*')} so that <archives-url>/{archive_name(1)} etc. "
        "can be downloaded by the crawler")


# ---------------------------------------------------------------------------- state

def load_state():
    if not os.path.exists(state_file):
        return {}
    with open(state_file) as f:
        state = json.load(f)
    # state files written before events were supported: occurrences keyed by gbifId
    state.setdefault("type", "occurrence")
    if "gbifIds" in state:
        state.setdefault("keys", state.pop("gbifIds"))
    if state["type"] != record_type.name:
        fail(f"{state_file} is a test of {state['type']} records, run with --type {state['type']} "
             "or use another --state")
    return state


def save_state(state):
    with open(state_file, "w") as f:
        json.dump(state, f, indent=2)


# ---------------------------------------------------------------------------- registry / API

def http(method, url, body=None, auth=False):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("Accept", "application/json")
    if data is not None:
        req.add_header("Content-Type", "application/json")
    if auth:
        user, password = os.environ.get("GBIF_USER"), os.environ.get("GBIF_PASSWORD")
        if not user or not password:
            fail("GBIF_USER and GBIF_PASSWORD must be set")
        token = base64.b64encode(f"{user}:{password}".encode()).decode()
        req.add_header("Authorization", f"Basic {token}")
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            text = resp.read().decode()
            return json.loads(text) if text.strip() else None
    except urllib.error.HTTPError as e:
        fail(f"{method} {url} -> {e.code} {e.read().decode()[:500]}")


def archive_last_modified(url):
    """Last-Modified of the archive, in seconds"""
    try:
        with urllib.request.urlopen(urllib.request.Request(url, method="HEAD"), timeout=30) as r:
            if r.status != 200:
                fail(f"{url} -> {r.status}")
            header = r.headers.get("Last-Modified")
            return parsedate_to_datetime(header).timestamp() if header else None
    except urllib.error.URLError as e:
        fail(f"Archive not downloadable: {url} ({e})")


def crawls(dataset):
    """(started, finishReason) of the latest crawls of the dataset, started in seconds"""
    page = http("GET", f"{API}/dataset/{dataset}/process?limit=10")
    return [
        (parse_time(p["startedCrawling"]), p.get("finishReason"))
        for p in page.get("results", [])
        if p.get("startedCrawling")
    ]


def parse_time(value):
    if isinstance(value, (int, float)):
        return value / 1000
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def ensure_newer_than_last_crawl(state, url, version, before_crawl):
    """The crawler downloads with If-Modified-Since the last crawl: an archive older than that is
    NOT_MODIFIED, even under a new URL"""
    if before_crawl:
        cmd = before_crawl.format(version=version, file=archive_name(version))
        log(f"Running: {cmd}")
        subprocess.run(cmd, shell=True, check=True)
    last_crawl = state.get("lastCrawl") or max((s for s, _ in crawls(state["dataset"])), default=None)
    while True:
        modified = archive_last_modified(url)
        if last_crawl is None or modified is None or modified > last_crawl:
            return
        log(f"{url} last modified {datetime.fromtimestamp(modified)}, before the last crawl "
            f"{datetime.fromtimestamp(last_crawl)}: the crawler would skip it as NOT_MODIFIED")
        input(f"Touch {archive_name(version)} on the server (or use --before-crawl) and press Enter... ")


def register_dataset(org, installation, records):
    title = f"HBase records test {records} {record_type.name} records {datetime.now():%Y-%m-%d %H:%M}"
    key = http(
        "POST",
        f"{API}/dataset",
        {
            "type": record_type.dataset_type,
            "title": title,
            "publishingOrganizationKey": org,
            "installationKey": installation,
            "language": "eng",
            "license": "http://creativecommons.org/licenses/by/4.0/legalcode",
        },
        auth=True,
    )
    log(f"Registered dataset {key} ({title})")
    return key


def set_endpoint(state, url):
    dataset = state["dataset"]
    if state.get("endpoint"):
        http("DELETE", f"{API}/dataset/{dataset}/endpoint/{state['endpoint']}", auth=True)
    state["endpoint"] = http(
        "POST", f"{API}/dataset/{dataset}/endpoint", {"type": "DWC_ARCHIVE", "url": url}, auth=True
    )
    save_state(state)
    log(f"Endpoint {state['endpoint']}: {url}")


def crawl(dataset):
    http("POST", f"{API}/dataset/{dataset}/crawl", auth=True)
    log(f"Crawl requested for {dataset}")


def index_count(dataset):
    if record_type.name == "occurrence":
        return http("GET", f"{API}/occurrence/search?datasetKey={dataset}&limit=0")["count"]
    return sum(es_indices(dataset).values())


def lookup_keys(dataset, ids):
    """occurrenceID -> gbifId, or eventID -> internalId, for the given ids the index returns"""
    result = {}
    for start in range(0, len(ids), LOOKUP_BATCH):
        batch = ids[start:start + LOOKUP_BATCH]
        if record_type.name == "occurrence":
            params = "&".join(f"occurrenceId={urllib.parse.quote(record_id(i))}" for i in batch)
            page = http("GET", f"{API}/occurrence/search?datasetKey={dataset}&{params}&limit={len(batch)}")
            for r in page["results"]:
                result[r.get("occurrenceID")] = r["key"]
        else:
            # read from the doc values, the _source of the index may be disabled
            body = {
                "size": len(batch),
                "_source": False,
                "docvalue_fields": [record_type.id_field],
                "query": {"bool": {"filter": [
                    {"term": {"datasetKey": dataset}},
                    {"terms": {record_type.id_field: [record_id(i) for i in batch]}},
                ]}},
            }
            for hit in http("POST", f"{es_url()}/{es_alias()}/_search", body)["hits"]["hits"]:
                result[hit["fields"][record_type.id_field][0]] = hit["_id"]
    return result


def index_steps(dataset, started):
    """(type, runner, state) of the steps of the execution started after the given time"""
    page = http("GET", f"{API}/pipelines/history/{dataset}?limit=5")
    steps = []
    for process in page.get("results", []):
        for execution in process.get("executions", []):
            if execution.get("created") and parse_time(execution["created"]) >= started - 60:
                steps += [(s["type"], s.get("runner"), s["state"]) for s in execution.get("steps", [])]
    return steps


# ---------------------------------------------------------------------------- HDFS (HttpFS)

_port_forward = None


def httpfs():
    global _port_forward
    if _port_forward is None:
        _port_forward = subprocess.Popen(
            kubectl(NAMESPACE, "port-forward", "svc/httpfs-nodeport", f"{HTTPFS_PORT}:14000"),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        atexit.register(_port_forward.terminate)
        time.sleep(3)
    return f"http://localhost:{HTTPFS_PORT}/webhdfs/v1"


def hdfs_status(path):
    """FileStatus of a path, None if it doesn't exist"""
    try:
        with urllib.request.urlopen(f"{httpfs()}{path}?op=GETFILESTATUS&user.name=hdfs", timeout=30) as r:
            return json.load(r)["FileStatus"]
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return None
        raise


def hdfs_list(path):
    try:
        with urllib.request.urlopen(f"{httpfs()}{path}?op=LISTSTATUS&user.name=hdfs", timeout=30) as r:
            return [f["pathSuffix"] for f in json.load(r)["FileStatuses"]["FileStatus"]]
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return []
        raise


def hdfs_read(path):
    with urllib.request.urlopen(f"{httpfs()}{path}?op=OPEN&user.name=hdfs", timeout=300) as r:
        return r.read()


def manifests(dataset):
    """state -> modification time (ms) of the manifest of the dataset, for the existing ones"""
    result = {}
    for state in ["", "_pending", "_previous", "_stale"]:
        status = hdfs_status(f"{manifests_path()}/{record_type.name}{state}/datasetKey={dataset}")
        if status:
            result[state or "current"] = status["modificationTime"]
    return result


def manifest_keys(dataset):
    """Keys in the current manifest of the dataset, None without pyarrow"""
    try:
        import pyarrow.parquet as pq
    except ImportError:
        return None
    path = f"{manifests_path()}/{record_type.name}/datasetKey={dataset}"
    return sum(
        pq.read_metadata(io.BytesIO(hdfs_read(f"{path}/{name}"))).num_rows
        for name in hdfs_list(path)
        if name.endswith(".parquet")
    )


def print_manifests(dataset):
    found = manifests(dataset)
    for state in ["current", "_pending", "_previous", "_stale"]:
        if state in found:
            extra = ""
            if state == "_stale":
                extra = " runs: " + ", ".join(
                    hdfs_list(f"{manifests_path()}/{record_type.name}_stale/datasetKey={dataset}"))
            log(f"  manifest {state:10} {datetime.fromtimestamp(found[state] / 1000)}{extra}")
        else:
            log(f"  manifest {state:10} -")


# ---------------------------------------------------------------------------- HBase

def row_key(key):
    """RecordsTableKey: salted gbifId for occurrences, the internalId for events"""
    if record_type.name == "occurrence":
        return f"{int(key) % 100:02d}:{key}"
    return key


def hbase_shell(script):
    proc = subprocess.run(
        kubectl(HBASE_NAMESPACE, "exec", "-i", HBASE_POD, "-c", "hbase", "--",
                "/stackable/hbase/bin/hbase", "shell", "-n"),
        input=script,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        fail(f"hbase shell failed:\n{proc.stdout[-2000:]}\n{proc.stderr[-2000:]}")
    return proc.stdout


def hbase_attempts(keys):
    """key -> m:attempt of its row, None when the row doesn't exist"""
    table = records_table()
    by_text = {str(k): k for k in keys}
    script = "".join(
        f"puts 'KEY {k}'\nget '{table}', '{row_key(k)}', 'm:attempt'\n" for k in keys
    )
    attempts, current = {k: None for k in keys}, None
    for line in hbase_shell(script).splitlines():
        m = re.match(r"^KEY (\S+)$", line.strip())
        if m and m.group(1) in by_text:
            current = by_text[m.group(1)]
            continue
        m = re.search(r"value=(\S+)", line)
        if m and current is not None:
            attempts[current] = m.group(1)
    return attempts


def hbase_interpreted(key):
    return hbase_shell(f"get '{records_table()}', '{row_key(key)}', 'd:interpreted'\n")


# ---------------------------------------------------------------------------- pipelines configuration

def spark_yaml():
    """pipelines-spark.yaml of the config map, read each time as it can be changed during the test"""
    proc = subprocess.run(
        kubectl(NAMESPACE, "get", "cm", "pipelines-spark-yaml",
                "-o", r"jsonpath={.data.pipelines-spark\.yaml}"),
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        fail(f"Can't read the pipelines-spark-yaml config map: {proc.stderr}")
    return proc.stdout


def config_section(name, yaml=None):
    """Lines of a top-level section of the pipelines configuration"""
    lines, inside = [], False
    for line in (yaml if yaml is not None else spark_yaml()).splitlines():
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        if not line[0].isspace():
            inside = line.split(":")[0].strip() == name
        elif inside:
            lines.append(line)
    return "\n".join(lines)


def config_value(section, key, yaml=None):
    m = re.search(rf"^\s*{key}:\s*(\S+)", config_section(section, yaml), re.M)
    return m.group(1).strip("'\"") if m else None


def config_int(section, key, default):
    value = config_value(section, key)
    return int(value.replace("_", "")) if value else default


def bulk_load_threshold():
    """bulkLoadIfRecordsMoreThan of the installed configuration"""
    return config_int("recordsTableConfig", "bulkLoadIfRecordsMoreThan", 1_000_000)


def source_enabled():
    """indexConfig.sourceEnabled of the installed configuration, true by default"""
    value = config_value("indexConfig", "sourceEnabled")
    return value is None or value.lower() == "true"


def es_alias():
    return config_value("indexConfig", record_type.alias_key) or record_type.default_alias


_records_config = None


def records_config():
    """Table and paths of the records tables, read once: they can't change during a test"""
    global _records_config
    if _records_config is None:
        yaml = spark_yaml()

        def hdfs_path(value, name):
            if not value:
                fail(f"No {name} in the pipelines-spark-yaml config map")
            # hdfs://<nameservice>/data/... -> /data/..., as read through HttpFS
            return re.sub(r"^[a-z]+://[^/]*", "", value).rstrip("/")

        table = config_value("recordsTableConfig", record_type.table_key, yaml)
        if not table:
            fail(f"No recordsTableConfig.{record_type.table_key} in the pipelines-spark-yaml config map")
        top = re.search(r"^outputPath:\s*(\S+)", yaml, re.M)
        _records_config = {
            "table": table,
            "manifests": hdfs_path(config_value("recordsTableConfig", "manifestPath", yaml),
                                   "recordsTableConfig.manifestPath"),
            "output": hdfs_path(top.group(1).strip("'\"") if top else None, "outputPath"),
            "hfile": config_value("recordsTableConfig", "hfilePath", yaml) or "records-hfile",
            "enabled": (config_value("recordsTableConfig", "enabled", yaml) or "false").lower() == "true",
        }
        log(f"{record_type.name} records: table {table}, manifests {_records_config['manifests']}, "
            f"output {_records_config['output']}")
        if not _records_config["enabled"]:
            log("  WARN recordsTableConfig.enabled is not true: nothing is written to HBase")
    return _records_config


def records_table():
    return records_config()["table"]


def manifests_path():
    return records_config()["manifests"]


# ---------------------------------------------------------------------------- Elasticsearch

def es_url():
    if es_url_override:
        return es_url_override.rstrip("/")
    section = config_section("elastic")
    m = re.search(r"esHosts:(.*?)(?:\n\s*\w+:|\Z)", section, re.S)
    urls = re.findall(r"https?://[^\s,'\"\]]+", m.group(1)) if m else []
    if not urls:
        fail("No elastic.esHosts in the pipelines-spark-yaml config map, use --es-url")
    return urls[0].rstrip("/")


def es_indices(dataset):
    """index -> documents of the dataset, for the indices of the occurrence or event alias"""
    body = {
        "size": 0,
        "query": {"term": {"datasetKey": dataset}},
        "aggs": {"indices": {"terms": {"field": "_index", "size": 100}}},
    }
    result = http("POST", f"{es_url()}/{es_alias()}/_search", body)
    return {b["key"]: b["doc_count"] for b in result["aggregations"]["indices"]["buckets"]}


def es_alias_count():
    return http("GET", f"{es_url()}/{es_alias()}/_count")["count"]


def es_index_exists(index):
    try:
        with urllib.request.urlopen(urllib.request.Request(f"{es_url()}/{index}", method="HEAD"), timeout=30):
            return True
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return False
        raise


def es_source_disabled(index):
    mappings = http("GET", f"{es_url()}/{index}/_mapping")[index]["mappings"]
    return mappings.get("_source", {}).get("enabled", True) is False


def has_field(source, path):
    """Whether the document has the field, given as a dotted path"""
    for name in path.split("."):
        if not isinstance(source, dict) or name not in source:
            return False
        source = source[name]
    return True


def check_index(dataset, keys, expected):
    """Checks the documents of the dataset against indexConfig.sourceEnabled, returns its index"""
    enabled = source_enabled()
    indices = es_indices(dataset)
    if sum(indices.values()) != expected:
        fail(f"{sum(indices.values())} documents of the dataset in {es_alias()}, {expected} expected")
    if len(indices) != 1:
        fail(f"Documents of the dataset in several indices: {indices}")
    index = next(iter(indices))
    own = index.startswith(dataset)
    disabled = es_source_disabled(index)

    # an index of the dataset alone was created by this load, with the current configuration
    if own and disabled == enabled:
        fail(f"{index} has the _source {'disabled' if disabled else 'enabled'}, "
             f"indexConfig.sourceEnabled is {str(enabled).lower()}")
    if not own and disabled == enabled:
        log(f"  WARN default index {index} has the _source {'disabled' if disabled else 'enabled'}, "
            f"created before indexConfig.sourceEnabled was {str(enabled).lower()}")

    for key in sorted(keys)[:ES_SAMPLE_SIZE]:
        doc = http("GET", f"{es_url()}/{index}/_doc/{key}")
        if not doc.get("found"):
            fail(f"Document {key} not found in {index}")
        source = doc.get("_source")
        sent = [f for f in record_type.unindexed if has_field(source, f)]
        if disabled:
            if source is not None:
                fail(f"Document {key} has a _source in {index}, whose _source is disabled")
        elif enabled and "verbatim" not in (source or {}):
            fail(f"Document {key} sent without verbatim, indexConfig.sourceEnabled is true")
        elif not enabled and sent:
            fail(f"Document {key} sent with {sent}, indexConfig.sourceEnabled is false")

    log(f"  index {index} ({'own' if own else 'default'}), _source "
        f"{'disabled' if disabled else 'enabled'}, indexConfig.sourceEnabled {str(enabled).lower()}, "
        f"{min(len(keys), ES_SAMPLE_SIZE)} documents checked")
    return index


# ---------------------------------------------------------------------------- checks

def wait_for_load(state, version, started_ms, timeout_min):
    """Waits until the index has the records of the version and the load is committed"""
    dataset = state["dataset"]
    expected = len(id_range(state["records"], version))
    step = record_type.index_step
    deadline = time.time() + timeout_min * 60
    while time.time() < deadline:
        reasons = [r for s, r in crawls(dataset) if s >= started_ms / 1000 - 60 and r]
        if reasons and reasons[0] != "NORMAL":
            fail(f"v{version} crawl finished with {reasons[0]}, nothing new was indexed")
        count = index_count(dataset)
        found = manifests(dataset)
        committed = (
            "current" in found
            and found["current"] >= started_ms
            and not {"_pending", "_previous", "_stale"} & found.keys()
        )
        steps = {t: f"{r}/{s}" for t, r, s in index_steps(dataset, started_ms / 1000)}
        log(f"  index {count}/{expected}, manifests {sorted(found)} committed={committed}, "
            f"{step} {steps.get(step, '-')}")
        if count == expected and committed:
            return steps
        time.sleep(POLL_SECONDS)
    fail(f"v{version} not indexed and committed after {timeout_min} min. Check the {record_type.name} "
         f"indexing logs (e.g. `kubectl --context {CONTEXT} -n {NAMESPACE} logs deploy/occurrence-indexing-standalone "
         "-c occurrence-indexing-standalone`, or the Airflow/Spark driver logs for DISTRIBUTED) "
         "for 'Loaded'/'Removed'")


def describe_change(count):
    """The value changed by v3, as written in the archive"""
    return f"{record_type.fields[-1]}={record_type.row(1, count)[-1]}"


def run_step(state, version, args):
    dataset, records = state["dataset"], state["records"]
    first, last, count = versions(records)[version]
    ids = list(id_range(records, version))
    log(f"=== {record_type.name} v{version}: test-{first}..test-{last} ({len(ids)} records), "
        f"{describe_change(count)}")
    url = f"{args.archives_url.rstrip('/')}/{archive_name(version)}"
    ensure_newer_than_last_crawl(state, url, version, args.before_crawl)
    set_endpoint(state, url)
    started_ms = int(time.time() * 1000)
    state["lastCrawl"] = started_ms / 1000
    save_state(state)
    crawl(dataset)

    steps = wait_for_load(state, version, started_ms, args.timeout_min)
    log(f"  steps: {steps}")

    # the records loaded, sampled; their keys are kept to check them once removed
    loaded = sample(ids)
    keys = lookup_keys(dataset, loaded)
    not_indexed = [record_id(i) for i in loaded if record_id(i) not in keys]
    if not_indexed:
        fail(f"{len(not_indexed)} sampled records not in the index: {not_indexed[:10]}")
    state.setdefault("keys", {}).update(keys)
    save_state(state)

    expected = {keys[record_id(i)] for i in loaded}
    attempt, removed, manifest_count = check_records(state, ids, expected, count)
    previous = state.get("attempt")
    if previous is not None and int(attempt) <= int(previous):
        fail(f"Rows weren't rewritten: attempt {attempt}, previous load {previous}")

    state["index"] = check_index(dataset, expected, len(ids))
    state["attempt"] = attempt
    state["version"] = version
    save_state(state)

    threshold = bulk_load_threshold()
    log(f"OK {record_type.name} v{version}: {len(ids)} records in the index, "
        f"manifest {'not counted (pip install pyarrow)' if manifest_count is None else f'{manifest_count} keys'}, "
        f"{len(expected)} sampled rows from attempt {attempt} in {records_table()}, "
        f"{removed} sampled removed records absent, {describe_change(count)}, "
        f"{'bulk load' if len(ids) > threshold else 'Puts'} (bulkLoadIfRecordsMoreThan {threshold}), "
        f"runner {steps.get(record_type.index_step, '?')}")
    print_manifests(dataset)


def check_records(state, ids, expected, count):
    """Checks the rows of the sampled keys in HBase (present from a single attempt, the removed
    records absent), the manifest and the staging directories. Returns the attempt of the rows,
    the sampled removed records and the manifest keys"""
    dataset = state["dataset"]
    table = records_table()
    current = {record_id(i) for i in ids}
    removed = {k for o, k in state["keys"].items() if o not in current}
    attempts = hbase_attempts(sorted(expected | removed))

    missing = sorted(k for k in expected if attempts[k] is None)
    if missing:
        fail(f"{len(missing)} of {len(expected)} sampled records missing from {table}: {missing[:10]}")
    left = sorted(k for k in removed if attempts[k] is not None)
    if left:
        fail(f"{len(left)} of {len(removed)} removed records still in {table}: {left[:10]}")

    loaded_attempts = {attempts[k] for k in expected}
    if len(loaded_attempts) != 1:
        fail(f"Rows of the dataset come from several attempts: {loaded_attempts}")
    attempt = loaded_attempts.pop()

    one = min(expected)
    if not re.search(record_type.varied(count), hbase_interpreted(one)):
        fail(f"d:interpreted of {one} in {table} doesn't have {describe_change(count)}")

    manifest_count = manifest_keys(dataset)
    if manifest_count is not None and manifest_count != len(ids):
        fail(f"Current manifest has {manifest_count} keys, {len(ids)} expected")

    config = records_config()
    work = f"{config['output']}/{dataset}/{attempt}/records-{record_type.name}"
    hfile = config["hfile"]
    leftovers = [d for d in [hfile, f"{hfile}-staging", "records-manifests"] if hdfs_status(f"{work}/{d}")]
    if leftovers:
        fail(f"Staging directories left in {work}: {leftovers}")
    return attempt, len(removed), manifest_count


def cmd_source(_args):
    """Checks the documents of the dataset against indexConfig.sourceEnabled, without crawling"""
    state = load_state()
    dataset = state.get("dataset") or fail(f"No dataset in {state_file}")
    version = state.get("version") or fail(f"Run the loads first: python3 {sys.argv[0]} run")
    current = {record_id(i) for i in id_range(state["records"], version)}
    keys = {k for o, k in state["keys"].items() if o in current}
    index = check_index(dataset, keys, len(current))
    log(f"OK source: {len(current)} documents in {index}")


def type_args():
    return "" if record_type.name == "occurrence" else f"--type {record_type.name} "


def cmd_run(args):
    state = load_state()
    if not state.get("dataset"):
        if not args.org or not args.installation:
            fail("--org and --installation are needed to register the dataset")
        records_config()  # fails before registering a dataset if the config map is incomplete
        state = {"type": record_type.name,
                 "dataset": register_dataset(args.org, args.installation, args.records),
                 "records": args.records}
        save_state(state)
    else:
        state.setdefault("records", args.records)
        if state["records"] != args.records:
            fail(f"{state_file} is a test of {state['records']} records, use another --state")
        log(f"Continuing with {record_type.name} dataset {state['dataset']} from {state_file}")
    for version in sorted(versions(args.records)):
        if version >= args.from_step:
            run_step(state, version, args)
    log(f"All loads OK. Next: python3 {sys.argv[0]} {type_args()}--state {state_file} delete")


def cmd_delete(args):
    state = load_state()
    dataset = state.get("dataset") or fail(f"No dataset in {state_file}")
    keys = sorted(set(state.get("keys", {}).values()))
    http("DELETE", f"{API}/dataset/{dataset}", auth=True)
    log(f"Deleted {record_type.name} dataset {dataset} in the registry, waiting for the dataset deleter")

    deadline = time.time() + args.timeout_min * 60
    while time.time() < deadline:
        found = manifests(dataset)
        rows = sum(a is not None for a in hbase_attempts(keys).values()) if keys else 0
        docs = sum(es_indices(dataset).values())
        log(f"  manifests {sorted(found)}, sampled rows left in {records_table()} {rows}/{len(keys)}, "
            f"documents {docs}")
        if not found and rows == 0 and docs == 0:
            log("OK delete: no documents, sampled rows or manifests left")
            return
        time.sleep(POLL_SECONDS)
    fail(f"Dataset not removed. Check that a DeleteDatasetOccurrencesMessage reached the "
         f"{record_type.dataset_type} DatasetDeleteCallback of the coordinator, e.g. "
         f"`kubectl --context {CONTEXT} -n {NAMESPACE} logs deploy/occurrence-dataset-deleter "
         "-c occurrence-dataset-deleter`")


def cmd_status(_args):
    state = load_state()
    dataset = state.get("dataset") or fail(f"No dataset in {state_file}")
    log(f"{record_type.name} dataset {dataset}, {state.get('records')} records, "
        f"last attempt checked {state.get('attempt')}")
    log(f"  index: {index_count(dataset)} records")
    manifest_count = manifest_keys(dataset)
    if manifest_count is not None:
        log(f"  current manifest: {manifest_count} keys")
    keys = sorted(set(state.get("keys", {}).values()))
    if keys:
        by_attempt = {}
        for a in hbase_attempts(keys).values():
            by_attempt[a] = by_attempt.get(a, 0) + 1
        log(f"  {records_table()}, sampled keys by attempt (None = no row): {by_attempt}")
    for index, docs in es_indices(dataset).items():
        log(f"  {index}: {docs} documents, _source "
            f"{'disabled' if es_source_disabled(index) else 'enabled'}")
    log(f"  indexConfig.sourceEnabled {str(source_enabled()).lower()}")
    print_manifests(dataset)


def main():
    global state_file, es_url_override, record_type, CONTEXT, NAMESPACE, HBASE_NAMESPACE
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--type", choices=sorted(TYPES), default="occurrence",
                        help="records tested, default occurrence")
    parser.add_argument("--state", help="state file, default records_test.state for occurrences, "
                        "records_test_event.state for events (next to the script)")
    parser.add_argument("--context", default=CONTEXT, help=f"kubectl context, default {CONTEXT}")
    parser.add_argument("--namespace", default=NAMESPACE,
                        help=f"namespace of the pipelines (config map, HttpFS), default {NAMESPACE}")
    parser.add_argument("--hbase-namespace", default=HBASE_NAMESPACE,
                        help=f"namespace of the HBase master pod, default {HBASE_NAMESPACE}")
    parser.add_argument("--es-url", help="Elasticsearch, default the first elastic.esHosts of the config map")
    sub = parser.add_subparsers(dest="command", required=True)
    build = sub.add_parser("build", help="build the test archives")
    build.add_argument("--records", type=int, default=100, help="records of v1, default 100")
    run = sub.add_parser("run", help="register the dataset (once) and run the loads")
    run.add_argument("--records", type=int, default=100, help="records of v1, as built")
    run.add_argument("--org", help="publishingOrganizationKey, to register the dataset")
    run.add_argument("--installation", help="installationKey, to register the dataset")
    run.add_argument("--archives-url", required=True,
                     help="URL where v1.zip, v2.zip, v3.zip (event-v1.zip... for events) are")
    run.add_argument("--from-step", type=int, default=1, choices=[1, 2, 3])
    run.add_argument("--timeout-min", type=int, default=60, help="per load, default 60")
    run.add_argument(
        "--before-crawl",
        help="shell command run before each crawl to refresh the archive's Last-Modified, {version} "
        "and {file} (v1.zip, event-v1.zip...) are replaced, "
        'e.g. "ssh labs.gbif.org touch public_html/test-archives/{file}"',
    )
    delete = sub.add_parser("delete", help="delete the dataset and check its records are removed")
    delete.add_argument("--timeout-min", type=int, default=60)
    sub.add_parser("source", help="check the documents of the dataset against indexConfig.sourceEnabled")
    sub.add_parser("status", help="print the state of the dataset")
    args = parser.parse_args()
    record_type = TYPES[args.type]
    state_file = args.state or os.path.join(SCRIPT_DIR, record_type.state_name)
    es_url_override = args.es_url
    CONTEXT, NAMESPACE, HBASE_NAMESPACE = args.context, args.namespace, args.hbase_namespace

    {"build": lambda a: build_archives(a.records), "run": cmd_run, "source": cmd_source, "delete": cmd_delete,
     "status": cmd_status}[args.command](args)

if __name__ == "__main__":
    main()
