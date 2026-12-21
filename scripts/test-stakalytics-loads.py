"""Check that the Stakalytics loader keeps the complete load before the latest until the next load.

dim_validator_attribution picks a load when it starts and reads it in later subqueries, so a load that lands while it
runs must leave the one it picked in place.

Run from the repository root against a ClickHouse server, which the loader reaches over HTTP:
CLICKHOUSE_URL=http://localhost:8123 python3 scripts/test-stakalytics-loads.py
"""

import os
import subprocess
import sys
import urllib.request
from pathlib import Path

DATABASE = "stakalytics_loads"
TABLE = "int_validator_attribution_stakalytics"
URL = os.environ["CLICKHOUSE_URL"]


def clickhouse(query):
    with urllib.request.urlopen(urllib.request.Request(URL, data=query.encode(), method="POST")) as response:
        return response.read().decode()


def create_table():
    migration = next(
        text for text in (p.read_text() for p in sorted(Path("migrations").glob("*.up.sql")))
        if f"CREATE TABLE {TABLE}_local ON CLUSTER" in text
    )
    ddl = migration.split(f"CREATE TABLE {TABLE}_local ON CLUSTER '{{cluster}}' (")[1]
    columns = ddl.split(") ENGINE")[0]
    key = ddl.split("ORDER BY ")[1].splitlines()[0]
    clickhouse(f"DROP DATABASE IF EXISTS {DATABASE}")
    clickhouse(f"CREATE DATABASE {DATABASE}")
    clickhouse(f"CREATE TABLE {DATABASE}.{TABLE} ({columns}) ENGINE = ReplacingMergeTree(updated_date_time) ORDER BY {key}")


def load(task_start):
    env = dict(
        os.environ,
        NETWORK="mainnet",
        SELF_DATABASE=DATABASE,
        SELF_TABLE=TABLE,
        TASK_START=str(task_start),
        STAKALYTICS_URL=(Path("models/scripts/testdata/stakalytics").resolve().as_uri() + "/"),
        STAKALYTICS_MAX_AGE_HOURS="0",
    )
    subprocess.run([sys.executable, "models/scripts/stakalytics.py"], env=env, check=True)


def complete_loads():
    return [
        int(line) for line in clickhouse(
            f"SELECT toUnixTimestamp(updated_date_time) FROM {DATABASE}.{TABLE} "
            "GROUP BY updated_date_time HAVING count() = any(load_rows) ORDER BY updated_date_time FORMAT TSV"
        ).split()
    ]


def all_loads():
    return [
        int(line) for line in clickhouse(
            f"SELECT DISTINCT toUnixTimestamp(updated_date_time) FROM {DATABASE}.{TABLE} ORDER BY 1 FORMAT TSV"
        ).split()
    ]


create_table()
first, second, third = 1_800_000_000, 1_800_021_600, 1_800_043_200

load(first)
load(second)
if complete_loads() != [first, second] or all_loads() != [first, second]:
    sys.exit(f"After a second load, the first must stay whole until the next one: complete {complete_loads()}, all {all_loads()}")

load(third)
if complete_loads() != [second, third] or all_loads() != [second, third]:
    sys.exit(f"A third load must remove the first and keep the second whole: complete {complete_loads()}, all {all_loads()}")

clickhouse(
    f"INSERT INTO {DATABASE}.{TABLE} SELECT * REPLACE (fromUnixTimestamp({first}) AS updated_date_time) "
    f"FROM {DATABASE}.{TABLE} WHERE updated_date_time = fromUnixTimestamp({second})"
)
load(third)
if complete_loads() != [second, third] or all_loads() != [second, third]:
    sys.exit(
        "A retry of the third load whose first cleanup failed must remove the first, keep the second whole and leave "
        f"the third as loaded: complete {complete_loads()}, all {all_loads()}"
    )

clickhouse(f"DROP DATABASE {DATABASE}")
print("Stakalytics loads: the load before the latest stays whole until the next load")
