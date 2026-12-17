"""Run every Lighter model on an empty and on a loaded dim_bridge_contract.

On mainnet with an empty registry each model must fail before it inserts, so CBT
retries the interval rather than recording it with no rows. With the registry
loaded it must run. On other networks, which have no Lighter contracts, it must run
on an empty registry and write nothing.

Run from the repository root, passing the clickhouse local command, with
python3 scripts/test-lighter-registry-guard.py clickhouse local
"""

import re
import subprocess
import sys
from pathlib import Path

MODELS = sorted(p.stem for p in Path("models/transformations").glob("int_lighter_*.sql"))
GUARD_ERROR = "dim_bridge_contract has no Lighter contracts yet"


def render(name, network="mainnet"):
    header, sql = Path(f"models/transformations/{name}.sql").read_text().split("---\n", 2)[1:]
    declared = set(re.findall(r'"\{\{\w+\}\}\.(\w+)"', header))
    missing = set(re.findall(r'{{ index .dep "{{\w+}}" "(\w+)"', sql)) - declared
    if missing:
        raise ValueError(f"{name} reads undeclared inputs {sorted(missing)}")
    sql = re.sub(r'{{ index .dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r'\1', sql)
    sql = sql.replace('`{{ .self.database }}`.`{{ .self.table }}`', name)
    sql = sql.replace('{{ .env.NETWORK }}', network).replace('{{ .task.start }}', '1800000000')
    sql = sql.replace('{{ .bounds.start }}', '21000000').replace('{{ .bounds.end }}', '27000000')
    return sql.rstrip() + ';\n'


def target(name):
    marker = f"CREATE TABLE {name}_local ON CLUSTER '{{cluster}}' ("
    migration = next(t for t in (p.read_text() for p in Path("migrations").glob("*.up.sql")) if marker in t)
    ddl = migration.split(marker)[1]
    columns = ddl.split(') ENGINE')[0]
    key = ddl.split('ORDER BY ')[1].splitlines()[0]
    return f"CREATE TABLE {name} ({columns}) ENGINE=ReplacingMergeTree(updated_date_time) ORDER BY {key};\n"


SOURCES = """
CREATE TABLE canonical_execution_logs (
    block_number UInt64, transaction_index UInt64, transaction_hash FixedString(66), internal_index UInt32,
    log_index UInt32, address String, topic0 String, topic1 Nullable(String), topic2 Nullable(String),
    topic3 Nullable(String), data Nullable(String), meta_network_name LowCardinality(String)
) ENGINE=ReplacingMergeTree ORDER BY (meta_network_name, block_number, transaction_hash, internal_index);
CREATE TABLE canonical_execution_traces (
    block_number UInt64, transaction_index UInt64, transaction_hash FixedString(66), internal_index UInt32,
    action_from String, action_to Nullable(String), action_input Nullable(String),
    action_call_type LowCardinality(String), trace_address Nullable(String), error Nullable(String),
    meta_network_name LowCardinality(String)
) ENGINE=ReplacingMergeTree ORDER BY (meta_network_name, block_number, transaction_hash, internal_index);
CREATE TABLE canonical_execution_storage_diffs (
    block_number UInt64, transaction_index UInt64, transaction_hash FixedString(66), internal_index UInt32,
    address String, slot String, from_value String, to_value String, meta_network_name LowCardinality(String)
) ENGINE=ReplacingMergeTree ORDER BY (meta_network_name, block_number, transaction_hash, internal_index);
CREATE TABLE canonical_execution_block (
    block_number UInt64, block_date_time DateTime, meta_network_name LowCardinality(String)
) ENGINE=ReplacingMergeTree ORDER BY (meta_network_name, block_number);
"""

setup = SOURCES + "".join(target(t) for t in ["dim_bridge_contract", *MODELS])
# The registry's later statements clear superseded rows, which a fresh table has none of.
load_registry = render("dim_bridge_contract").split(";")[0] + ";\n"

failures = []
for name in MODELS:
    empty = subprocess.run(sys.argv[1:] + ["--multiquery"], input=setup + render(name),
                           capture_output=True, text=True)
    if empty.returncode == 0 or GUARD_ERROR not in empty.stderr:
        failures.append(f"{name} ran on an empty registry: {empty.stderr.strip()[:300]}")

    other = subprocess.run(sys.argv[1:] + ["--multiquery"],
                           input=setup + render(name, "hoodi") + f"SELECT throwIf(count() != 0, 'wrote rows') FROM {name};",
                           capture_output=True, text=True)
    if other.returncode != 0:
        failures.append(f"{name} did not run empty off mainnet: {other.stderr.strip()[:300]}")

    loaded = subprocess.run(sys.argv[1:] + ["--multiquery"], input=setup + load_registry + render(name),
                            capture_output=True, text=True)
    if loaded.returncode != 0:
        failures.append(f"{name} failed on a loaded registry: {loaded.stderr.strip()[:300]}")

if failures:
    sys.exit("\n".join(failures))
print(f"{len(MODELS)} Lighter models fail on an empty mainnet registry, run on a loaded one and run empty elsewhere")
