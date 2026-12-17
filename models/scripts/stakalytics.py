#!/usr/bin/env python3
"""Loads the Stakalytics attributed validator set (https://pintail.xyz/staking/treemap/data/dataset/).

Stakalytics publishes who stands behind every active mainnet validator daily under CC BY 4.0, crediting
"Stakalytics (pintail.xyz/staking)". The manifest names the licence and the sha256 of every file; a run stops
without writing when the licence changes, a file fails its hash, or the data is older than STAKALYTICS_MAX_AGE_HOURS.

SELF_TABLE picks what is loaded:

- int_validator_attribution_stakalytics: one row per validator per interval it kept one attribution, from
  attributions.parquet, with the organisation and allocator of its box from boxes.csv. validators.csv.gz only
  describes the latest epoch: the interval holding it takes the validator's operator, principal and custodian, and
  an earlier interval takes the operator its box's current validators all share, else the validator's current
  operator when the allocator is the same. Exited validators in boxes with several operators have none.
  A dataset older than the one loaded is skipped, and everything is written in one insert.
- dim_stakalytics_entity: entities.csv, with the owner of each operator organisation from validators.csv.gz.

Only STAKALYTICS_NETWORK (mainnet) has data; other networks load nothing. STAKALYTICS_URL may be a file:// URL,
and STAKALYTICS_MAX_AGE_HOURS=0 skips the age check, as the tests do with the sample in testdata/stakalytics. ClickHouse parses the Parquet file, as
the CBT image ships python3 without third-party packages.
"""

import base64
import csv
import gzip
import hashlib
import io
import json
import os
import sys
import urllib.parse
import urllib.request
from datetime import datetime, timezone

DEFAULT_URL = "https://pintail.xyz/staking/treemap/data/dataset/"
LICENCE = "CC-BY-4.0"
FORMAT_PREFIX = "stakalytics-treemap-dataset/"
HTTP_TIMEOUT = 300
USER_AGENT = "ethpandaops/xatu-cbt"


def clickhouse(query, data=b"", params=None, settings=None):
    parsed = urllib.parse.urlparse(os.environ["CLICKHOUSE_URL"])
    netloc = parsed.hostname + (f":{parsed.port}" if parsed.port else "")
    args = dict(urllib.parse.parse_qsl(parsed.query))
    args["query"] = query
    for name, value in (params or {}).items():
        args[f"param_{name}"] = value
    args.update(settings or {})
    target = urllib.parse.urlunparse((parsed.scheme, netloc, parsed.path or "/", "", urllib.parse.urlencode(args), ""))
    request = urllib.request.Request(target, data=data, method="POST")
    if parsed.username:
        credentials = f"{urllib.parse.unquote(parsed.username)}:{urllib.parse.unquote(parsed.password or '')}"
        request.add_header("Authorization", "Basic " + base64.b64encode(credentials.encode()).decode())
    try:
        with urllib.request.urlopen(request, timeout=HTTP_TIMEOUT) as response:
            return response.read().decode()
    except urllib.error.HTTPError as err:
        raise RuntimeError(f"ClickHouse HTTP {err.code}: {err.read().decode()[:1000]}") from err


def fetch(url):
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(request, timeout=HTTP_TIMEOUT) as response:
        return response.read()


class Dataset:
    def __init__(self, base):
        self.base = base if base.endswith("/") else base + "/"
        self.manifest = json.loads(fetch(self.base + "manifest.json"))
        if self.manifest.get("licence") != LICENCE:
            raise ValueError(f"manifest licence is {self.manifest.get('licence')!r}, expected {LICENCE}")
        if not str(self.manifest.get("format", "")).startswith(FORMAT_PREFIX):
            raise ValueError(f"unknown dataset format {self.manifest.get('format')!r}")
        self.hashes = {f["name"]: f["sha256"] for f in self.manifest["files"]}
        self.through_epoch = int(self.manifest["through_epoch"])
        self.through_time = datetime.fromisoformat(self.manifest["through_time"].replace("Z", "+00:00"))

    def check_age(self, max_hours):
        age = datetime.now(timezone.utc) - self.through_time
        if max_hours and age.total_seconds() > max_hours * 3600:
            raise ValueError(f"data runs through {self.through_time.isoformat()}, older than {max_hours}h")

    def file(self, name):
        body = fetch(self.base + name)
        digest = hashlib.sha256(body).hexdigest()
        if digest != self.hashes.get(name):
            raise ValueError(f"{name} has sha256 {digest}, the manifest says {self.hashes.get(name)}")
        return body

    def csv(self, name):
        body = self.file(name)
        if name.endswith(".gz"):
            body = gzip.decompress(body)
        return body


def target(table):
    return f"`{os.environ['SELF_DATABASE']}`.`{table}`"


def cleanup(table, before):
    cluster = os.environ.get("CLICKHOUSE_CLUSTER", "")
    local = f"`{os.environ['SELF_DATABASE']}`.`{table}{os.environ.get('CLICKHOUSE_LOCAL_SUFFIX', '') if cluster else ''}`"
    on_cluster = f" ON CLUSTER '{cluster}'" if cluster else ""
    settings = " SETTINGS lightweight_deletes_sync = 0" if cluster else ""
    clickhouse(f"DELETE FROM {local}{on_cluster} WHERE updated_date_time < fromUnixTimestamp({before}){settings}")


def box_operators(validators):
    """The operator fields every current validator of a box shares, which hold for the box's earlier intervals too."""
    fields = ("operator", "operator_organisation", "operator_basis", "operator_method", "operator_owner")
    seen = {}
    for row in csv.DictReader(io.StringIO(validators.decode())):
        values = seen.setdefault(row["box_id"], {field: set() for field in fields})
        for field in fields:
            values[field].add(row[field])
    shared = {}
    for box, values in seen.items():
        shared[box] = {field: next(iter(v)) if len(v) == 1 else "" for field, v in values.items()}
        if not shared[box]["operator"] and not shared[box]["operator_organisation"]:
            shared[box].update(operator_basis="", operator_method="")
    return shared


def load_attribution(dataset, table, task_start):
    loaded = clickhouse(f"SELECT max(snapshot_epoch) FROM {target(table)} FORMAT TSV").strip()
    if loaded and int(loaded) > dataset.through_epoch:
        print(f"Already loaded data through epoch {loaded}, newer than this dataset's {dataset.through_epoch}; nothing to load")
        return
    boxes = list(csv.DictReader(io.StringIO(dataset.csv("boxes.csv").decode())))
    attributions = dataset.file("attributions.parquet")
    validators = dataset.csv("validators.csv.gz")
    operators = box_operators(validators)
    quote = lambda value: "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"
    as_array = lambda values: "[" + ",".join(quote(v) for v in values) + "]"
    box_field = lambda field: as_array(operators.get(b["box_id"], {}).get(field, "") for b in boxes)
    session = {"session_id": f"stakalytics-{os.environ['SELF_DATABASE']}-{task_start}", "session_timeout": "600"}
    clickhouse(
        """CREATE TEMPORARY TABLE current_validators (validator_index UInt32, allocator String, operator String, operator_basis String,
            operator_method String, operator_organisation String, operator_owner String, principal String,
            custodian String) ENGINE = Memory""",
        settings=session,
    )
    clickhouse(
        "INSERT INTO current_validators FORMAT CSVWithNames",
        validators,
        settings={**session, "input_format_skip_unknown_fields": "1"},
    )
    current = f"from_epoch <= {dataset.through_epoch} AND (to_epoch IS NULL OR to_epoch > {dataset.through_epoch})"
    box = lambda name: f"transform(a.node_id, {{box:Array(Int64)}}, {{{name}:Array(String)}}, '')"
    same_allocator = f"v.allocator != '' AND v.allocator = {box('allocator')}"
    known = f"{box('box_operator')} != '' OR {box('box_operator_organisation')} != ''"
    operator = lambda name: f"multiIf({current}, v.{name}, {known}, {box('box_' + name)}, {same_allocator}, v.{name}, '')"
    clickhouse(
        f"""INSERT INTO {target(table)} (updated_date_time, validator_index, from_epoch, to_epoch, organisation,
            allocator, allocator_basis, allocator_method, operator, operator_organisation, operator_basis,
            operator_method, operator_owner, principal, custodian, snapshot_epoch)
        SELECT
            fromUnixTimestamp({task_start}),
            toUInt32(a.validator_index) AS validator_index,
            toUInt32(a.from_epoch) AS from_epoch,
            CAST(a.to_epoch AS Nullable(UInt32)) AS to_epoch,
            {box("organisation")},
            {box("allocator")},
            {box("basis")},
            {box("method")},
            {operator("operator")},
            {operator("operator_organisation")},
            {operator("operator_basis")},
            {operator("operator_method")},
            {operator("operator_owner")},
            if({current}, v.principal, ''),
            if({current}, v.custodian, ''),
            {dataset.through_epoch}
        FROM input('validator_index Int64, from_epoch Int64, to_epoch Nullable(Int64), node_id Int64') AS a
        LEFT JOIN current_validators AS v ON v.validator_index = toUInt32(a.validator_index)
        SETTINGS join_use_nulls = 0
        FORMAT Parquet""",
        attributions,
        {
            "box": "[" + ",".join(b["box_id"] for b in boxes) + "]",
            "organisation": as_array(b["organisation"] for b in boxes),
            "allocator": as_array(b["allocator"] for b in boxes),
            "basis": as_array(b["basis"] for b in boxes),
            "method": as_array(b["method"] for b in boxes),
            "box_operator": box_field("operator"),
            "box_operator_organisation": box_field("operator_organisation"),
            "box_operator_basis": box_field("operator_basis"),
            "box_operator_method": box_field("operator_method"),
            "box_operator_owner": box_field("operator_owner"),
        },
        settings=session,
    )
    cleanup(table, task_start)
    rows = clickhouse(f"SELECT count(), countIf(operator_organisation != '') FROM {target(table)} FINAL FORMAT TSV").split()
    print(f"Loaded {rows[0]} attribution intervals, {rows[1]} with an operator organisation, through epoch {dataset.through_epoch}")


def load_entities(dataset, table, task_start):
    owners = {}
    for row in csv.DictReader(io.StringIO(dataset.csv("validators.csv.gz").decode())):
        if row["operator_organisation"] and row["operator_owner"]:
            owners[row["operator_organisation"]] = row["operator_owner"]
    records = []
    for row in csv.DictReader(io.StringIO(dataset.csv("entities.csv").decode())):
        records.append(
            {
                "updated_date_time": task_start,
                "entity": row["entity"],
                "name": row["name"],
                "kind": row["kind"],
                "parent": row["parent"],
                "organisation": row["organisation"],
                "owner": owners.get(row["entity"], ""),
                "url": row["url"],
            }
        )
    clickhouse(
        f"INSERT INTO {target(table)} FORMAT JSONEachRow",
        "\n".join(json.dumps(r) for r in records).encode(),
    )
    cleanup(table, task_start)
    print(f"Loaded {len(records)} entities, {len(owners)} operator owners")


def main():
    network = os.environ.get("NETWORK", os.environ["SELF_DATABASE"])
    if network != os.environ.get("STAKALYTICS_NETWORK", "mainnet"):
        print(f"Stakalytics has no data for {network}, nothing to load")
        return
    table = os.environ["SELF_TABLE"]
    task_start = int(os.environ.get("TASK_START", int(datetime.now(timezone.utc).timestamp())))
    dataset = Dataset(os.environ.get("STAKALYTICS_URL", DEFAULT_URL))
    dataset.check_age(int(os.environ.get("STAKALYTICS_MAX_AGE_HOURS", "96")))
    loaders = {
        "int_validator_attribution_stakalytics": load_attribution,
        "dim_stakalytics_entity": load_entities,
    }
    if table not in loaders:
        raise ValueError(f"no Stakalytics loader for {table}")
    loaders[table](dataset, table, task_start)


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print(f"ERROR: {e}", file=sys.stderr)
        sys.exit(1)
