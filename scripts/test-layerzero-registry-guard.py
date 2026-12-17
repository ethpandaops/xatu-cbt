"""Check that the LayerZero models refuse to run until dim_bridge_contract lists LayerZero.

On mainnet each model reading the registry runs once against an empty registry,
where it must fail with the guard's error, and once after the registry's insert,
where it must succeed. On another network the registry stays empty, since it only
lists mainnet contracts, so each model must run without the guard stopping it. Run from the repository root with a clickhouse local command, such as
CLICKHOUSE_LOCAL="clickhouse local" python3 scripts/test-layerzero-registry-guard.py
"""

import os
import re
import shlex
import subprocess
import sys
from pathlib import Path

GUARDED = [
    "int_layerzero_packet_sent",
    "int_layerzero_dvn_verification",
    "int_layerzero_packet_inbound_event",
    "int_layerzero_lz_receive_call",
    "int_layerzero_config_change",
    "int_layerzero_oft_transfer",
]
ERROR = "dim_bridge_contract has no LayerZero contracts yet"
EXTERNAL = """
CREATE TABLE canonical_execution_logs (
    block_number UInt64, transaction_index UInt64, transaction_hash FixedString(66), internal_index UInt32,
    log_index UInt32, address String, topic0 String, topic1 Nullable(String), topic2 Nullable(String),
    topic3 Nullable(String), data Nullable(String), meta_network_name LowCardinality(String)
) ENGINE=ReplacingMergeTree ORDER BY (meta_network_name, block_number, transaction_hash, log_index);
CREATE TABLE canonical_execution_traces (
    block_number UInt64, transaction_index UInt64, transaction_hash FixedString(66), internal_index UInt32,
    action_from String, action_to Nullable(String), action_value UInt256, action_gas UInt64,
    action_input Nullable(String), action_call_type LowCardinality(String), result_gas_used UInt64,
    trace_address Nullable(String), error Nullable(String), meta_network_name LowCardinality(String)
) ENGINE=ReplacingMergeTree ORDER BY (meta_network_name, block_number, transaction_hash, internal_index);
CREATE TABLE canonical_execution_erc20_transfers (
    block_number UInt64, transaction_index UInt64, transaction_hash FixedString(66), internal_index UInt32,
    log_index UInt64, erc20 String, from_address String, to_address String, value UInt256,
    meta_network_name LowCardinality(String)
) ENGINE=ReplacingMergeTree ORDER BY (meta_network_name, block_number, transaction_hash, log_index);
CREATE TABLE canonical_execution_block (
    block_number UInt64, block_date_time DateTime, meta_network_name LowCardinality(String)
) ENGINE=ReplacingMergeTree ORDER BY (meta_network_name, block_number);
"""


def statements(name, network="mainnet"):
    sql = Path(f"models/transformations/{name}.sql").read_text().split("---\n", 2)[2]
    sql = re.sub(r'{{ index .dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r"\1", sql)
    sql = sql.replace("`{{ .self.database }}`.`{{ .self.table }}`", name)
    sql = sql.replace("{{ .env.NETWORK }}", network).replace("{{ .task.start }}", "1800000000")
    sql = sql.replace("{{ .bounds.start }}", "26642000").replace("{{ .bounds.end }}", "26645999")
    return [s.strip() for s in sql.split(";") if s.strip()]


def table(name):
    marker = f"CREATE TABLE {name}_local ON CLUSTER '{{cluster}}' ("
    migration = next(t for t in (p.read_text() for p in Path("migrations").glob("*.up.sql")) if marker in t)
    ddl = migration.split(marker)[1]
    columns = ddl.split(") ENGINE")[0]
    key = ddl.split("ORDER BY ")[1].splitlines()[0]
    return f"CREATE TABLE {name} ({columns}) ENGINE=ReplacingMergeTree(updated_date_time) ORDER BY {key};"


def run(sql):
    command = shlex.split(os.environ.get("CLICKHOUSE_LOCAL", "clickhouse local")) + ["--multiquery"]
    return subprocess.run(command, input=sql, capture_output=True, text=True)


def main():
    setup = EXTERNAL + table("dim_bridge_contract") + "\n"
    registry_insert = statements("dim_bridge_contract")[0] + ";\n"
    failures = []
    for name in GUARDED:
        model = ";\n".join(statements(name)) + ";\n"
        setup_model = setup + table(name) + "\n"

        empty = run(setup_model + model)
        if empty.returncode == 0 or ERROR not in empty.stderr:
            failures.append(f"{name} ran on an empty registry: {empty.stderr.strip()[:300]}")

        loaded = run(setup_model + registry_insert + model)
        if loaded.returncode != 0:
            failures.append(f"{name} failed with the registry loaded: {loaded.stderr.strip()[:300]}")

        sepolia = run(
            setup_model
            + statements("dim_bridge_contract", "sepolia")[0] + ";\n"
            + ";\n".join(statements(name, "sepolia")) + ";\n"
        )
        if sepolia.returncode != 0:
            failures.append(f"{name} failed on sepolia, where the registry is empty: {sepolia.stderr.strip()[:300]}")

    for failure in failures:
        print(failure, file=sys.stderr)
    if failures:
        sys.exit(1)
    print(f"{len(GUARDED)} models wait for the registry on mainnet, run once it is loaded, and run on sepolia")


main()
