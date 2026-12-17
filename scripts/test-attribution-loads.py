"""Check that dim_validator_attribution reads only a Stakalytics load every shard has fully received.

A load reaches the shards one at a time, and loads repeat their keys day to day. A partial newer load, merged
with the complete one before it, must leave the complete load whole, and the attribution must keep reading it
until the newer load is complete.

Run from the repository root with
python3 scripts/test-attribution-loads.py | clickhouse local --multiquery
"""

import re
from pathlib import Path

MODEL = "dim_validator_attribution"
LOADS = "int_validator_attribution_stakalytics"


def target(name):
    migration = next(
        text for text in (p.read_text() for p in sorted(Path("migrations").glob("*.up.sql")))
        if f"CREATE TABLE {name}_local ON CLUSTER" in text
    )
    ddl = migration.split(f"CREATE TABLE {name}_local ON CLUSTER '{{cluster}}' (")[1]
    columns = ddl.split(") ENGINE")[0]
    key = ddl.split("ORDER BY ")[1].splitlines()[0]
    print(f"CREATE TABLE {name} ({columns}) ENGINE=ReplacingMergeTree(updated_date_time) ORDER BY {key};")


def render(task):
    sql = Path(f"models/transformations/{MODEL}.sql").read_text().split("---\n", 2)[2]
    sql = re.sub(r'{{ index .dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r"\1", sql)
    sql = re.sub(r"`{{ \.self\.database }}`\.`{{ \.self\.table }}[^`]*`", MODEL, sql)
    sql = re.sub(r"`{{ \.self\.database }}`\.`(\w+)`", r"\1", sql)
    sql = re.sub(r"{{ if \.clickhouse\.cluster }}.*?{{ end }}", "", sql, flags=re.S)
    sql = re.sub(r'{{ if ne \.env\.NETWORK "mainnet" }}.*?{{ end }}', "", sql, flags=re.S)
    sql = re.sub(
        r'{{ if eq \.env\.NETWORK \(or \.env\.STAKALYTICS_NETWORK "mainnet"\) }}(.*?){{ end }}',
        lambda m: m[1].split("{{ else }}")[0], sql, flags=re.S,
    )
    sql = sql.replace("{{ .task.start }}", str(task))
    if "{{" in sql:
        raise ValueError(f"{MODEL} has a template this check cannot render: {re.findall(r'{{.*?}}', sql)}")
    for statement in sql.split(";"):
        if re.sub(r"--[^\n]*", "", statement).strip():
            print(statement.strip() + ";")


def load(updated, validators, organisation, rows):
    values = ", ".join(
        f"(fromUnixTimestamp({updated}), {v}, 100, NULL, '{organisation}', '{organisation}/1', 'derived', 'm', "
        f"'', '', '', '', '', '', '', 500, {rows})"
        for v in validators
    )
    print(f"INSERT INTO {LOADS} VALUES {values};")


def expect(check, message):
    print(f"SELECT throwIf(NOT ({check}), '{message}');")


for name in (LOADS, MODEL):
    target(name)
print("""
CREATE TABLE fct_rocketpool_validator (updated_date_time DateTime, validator_index UInt32, node_operator String)
    ENGINE = ReplacingMergeTree(updated_date_time) ORDER BY validator_index;
CREATE TABLE dim_node (updated_date_time DateTime, validator_index UInt32, source String, tags Array(String))
    ENGINE = ReplacingMergeTree(updated_date_time) ORDER BY validator_index;
CREATE TABLE dim_entity_address_seed (updated_date_time DateTime, withdrawal_address String, organisation String,
    operator_organisation String) ENGINE = ReplacingMergeTree(updated_date_time) ORDER BY withdrawal_address;
CREATE TABLE dim_validator (updated_date_time DateTime, validator_index UInt32, withdrawal_address Nullable(String),
    status String, effective_balance Nullable(UInt64)) ENGINE = ReplacingMergeTree(updated_date_time) ORDER BY validator_index;
""")

load(1000, range(1, 11), "a", 10)
load(2000, range(1, 5), "b", 10)
print(f"OPTIMIZE TABLE {LOADS} FINAL;")
expect(f"(SELECT count() FROM {LOADS} WHERE updated_date_time = fromUnixTimestamp(1000)) = 10",
       "A merge must keep a complete load whole when a newer load repeats its keys")

render(3000)
expect(f"(SELECT count(), countIf(organisation = 'a') FROM {MODEL} FINAL) = (10, 10)",
       "A partial newer load must leave the attribution on the complete load before it")

load(2000, range(5, 11), "b", 10)
render(4000)
expect(f"(SELECT count(), countIf(organisation = 'b') FROM {MODEL} FINAL) = (10, 10)",
       "The attribution must move to a newer load once it is complete")
