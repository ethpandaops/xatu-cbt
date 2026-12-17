"""Check the execution head models, block status and execution reorg rollups.

It loads raw head_execution_* rows for blocks 100 to 102, runs the head models over blocks 100 and 101, and checks that
a contested height keeps a row per block hash, that copies from both collectors and from a restart collapse, that a
collector whose node served no receipts leaves neither the block's log count nor a transaction's outcome empty
while the other collector has them, and that a transaction in two competing blocks keeps each block's outcome.

Then it loads blocks 200 to 206, with one-block reorgs at the neighbouring heights 202 and 203 and a two-block reorg
at 205, runs the head model over them, and adds an orphan at 204 that lands after it. It checks that
fct_execution_block waits while Cannon lacks a height of its range, marks each block canonical or orphaned,
including the late orphan, and that the rollups count three reorgs of depth 1 and one of depth 2, keeping the
neighbouring ones apart.

Run from the repository root with
python3 scripts/test-execution-head-models.py | clickhouse local --multiquery
"""

import re
from pathlib import Path

MODELS = ["fct_execution_block_head", "fct_execution_transaction_head"]
STATUS_MODELS = ["fct_execution_block", "fct_execution_reorg_hourly", "fct_execution_reorg_daily"]
START, END = 100, 101


def table(name):
    marker = f"CREATE TABLE {name}_local ON CLUSTER '{{cluster}}' ("
    ddl = next(t for t in (p.read_text() for p in Path("migrations").glob("*.up.sql")) if marker in t).split(marker)[1]
    columns = ddl.split(") ENGINE")[0]
    order = ddl.split("ORDER BY (")[1].split(")")[0]
    return f"CREATE TABLE {name} ({columns}) ENGINE=ReplacingMergeTree(updated_date_time) ORDER BY ({order});"


def render(name, task_start, start=START, end=END):
    sql = Path(f"models/transformations/{name}.sql").read_text().split("---\n", 2)[2]
    sql = re.sub(r'{{ index .dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r"\1", sql)
    sql = sql.replace("`{{ .self.database }}`.`{{ .self.table }}`", name)
    sql = sql.replace("{{ .env.NETWORK }}", "mainnet").replace("{{ .task.start }}", str(task_start))
    sql = sql.replace("{{ .bounds.start }}", str(start)).replace("{{ .bounds.end }}", str(end))
    if "{{" in sql:
        raise ValueError(f"{name} has template left: {re.findall(r'{{.*?}}', sql)}")
    statements = [s.strip() for s in sql.split(";")]
    return [s for s in statements if s and not all(line.lstrip().startswith("--") for line in s.splitlines())]


def h(c):
    return "0x" + c * 64


RAW = """
CREATE TABLE head_execution_block (
    updated_date_time DateTime, block_date_time DateTime64(3), block_number UInt64, block_hash FixedString(66),
    author Nullable(String), gas_used Nullable(UInt64), gas_limit UInt64, base_fee_per_gas Nullable(UInt64),
    parent_hash FixedString(66), blob_gas_used Nullable(UInt64), excess_blob_gas Nullable(UInt64),
    transaction_count UInt32, log_count Nullable(UInt32), meta_client_name LowCardinality(String),
    meta_network_name LowCardinality(String)
) ENGINE = ReplacingMergeTree(updated_date_time) ORDER BY (meta_network_name, block_number, block_hash, meta_client_name);
CREATE TABLE head_execution_transaction (
    updated_date_time DateTime, block_date_time DateTime64(3), block_number UInt64, block_hash FixedString(66),
    transaction_index UInt64, transaction_hash FixedString(66), nonce UInt64, from_address String,
    to_address Nullable(String), value UInt256, gas_limit UInt64, gas_price UInt128, transaction_type UInt8,
    n_input_bytes UInt32, blob_versioned_hashes Array(FixedString(66)), meta_client_name LowCardinality(String),
    meta_network_name LowCardinality(String)
) ENGINE = ReplacingMergeTree(updated_date_time) ORDER BY (meta_network_name, block_number, block_hash, transaction_hash);
CREATE TABLE head_execution_receipt (
    updated_date_time DateTime, block_date_time DateTime64(3), block_number UInt64, block_hash FixedString(66),
    transaction_index UInt64, transaction_hash FixedString(66), contract_address Nullable(FixedString(42)),
    gas_used UInt64, effective_gas_price Nullable(UInt64), status Nullable(Bool),
    meta_client_name LowCardinality(String), meta_network_name LowCardinality(String)
) ENGINE = ReplacingMergeTree(updated_date_time) ORDER BY (meta_network_name, block_number, block_hash, transaction_hash);
"""

A, B, C, D = h("a"), h("b"), h("c"), h("d")
T1, T2, T3 = h("1"), h("2"), h("3")
GETH, RETH = "ethpandaops/mainnet/geth", "ethpandaops/mainnet/reth"
CREATED = "0x" + "e" * 40

print(RAW)
for name in MODELS + STATUS_MODELS:
    print(table(name))

# Block 100 has two competing blocks: A, which both collectors adopted, and B, which only geth saw and whose
# receipts its node never served. reth sent A twice, as after a restart. Block 101 is C, built on A, whose receipts
# reth's node did not serve, in a row written after geth's. Block 102 is outside the range.
blocks = [
    (1000, 100, A, h("0"), 2, 3, GETH),
    (1001, 100, A, h("0"), 2, 3, RETH),
    (1100, 100, A, h("0"), 2, 3, RETH),
    (1002, 100, B, h("0"), 1, "NULL", GETH),
    (1010, 101, C, A, 1, 1, GETH),
    (1020, 101, C, A, 1, "NULL", RETH),
    (1030, 102, D, C, 0, 0, GETH),
]
print("INSERT INTO head_execution_block VALUES " + ", ".join(
    f"({t}, {1700000000 + 12 * (n - 100)}, {n}, '{hash_}', '0x{'f' * 40}', 30000000, 36000000, 7, '{parent}', "
    f"NULL, NULL, {tc}, {lc}, '{who}', 'mainnet')"
    for t, n, hash_, parent, tc, lc, who in blocks) + ";")

transactions = [
    (100, A, 0, T1, GETH), (100, A, 0, T1, RETH), (100, A, 1, T2, GETH), (100, A, 1, T2, RETH),
    (100, B, 0, T1, GETH), (101, C, 0, T3, GETH), (101, C, 0, T3, RETH),
]
print("INSERT INTO head_execution_transaction VALUES " + ", ".join(
    f"(1000, {1700000000 + 12 * (n - 100)}, {n}, '{hash_}', {i}, '{tx}', 5, '0x{'1' * 40}', "
    f"{'NULL' if tx == T3 else repr('0x' + '2' * 40)}, 1000000000000000000, 21000, 9, 2, 0, [], '{who}', 'mainnet')"
    for n, hash_, i, tx, who in transactions) + ";")

receipts = [
    (100, A, 0, T1, "NULL", 21000, "true", GETH),
    (100, A, 0, T1, "NULL", 21000, "true", RETH),
    (100, A, 1, T2, "NULL", 50000, "true", GETH),
    (101, C, 0, T3, f"'{CREATED}'", 60000, "false", GETH),
]
print("INSERT INTO head_execution_receipt VALUES " + ", ".join(
    f"(1000, {1700000000 + 12 * (n - 100)}, {n}, '{hash_}', {i}, '{tx}', {created}, {gas}, 9, {status}, '{who}', 'mainnet')"
    for n, hash_, i, tx, created, gas, status, who in receipts) + ";")

for name in MODELS:
    for statement in render(name, 1800000000):
        print(statement + ";")

block_checks = {
    "a contested height keeps a row per block hash, and the range ends at its bound": (
        f"count() = 3 AND countIf(block_number = 100) = 2 AND countIf(block_hash = '{D}') = 0"
    ),
    "copies from both collectors and a restart collapse, and count the collectors": (
        f"countIf(block_hash = '{A}' AND collector_count = 2 AND log_count = 3 AND transaction_count = 2) = 1"
    ),
    "a block no collector's node served receipts for has no log count": (
        f"countIf(block_hash = '{B}' AND collector_count = 1 AND log_count IS NULL) = 1"
    ),
    "a collector without receipts does not empty another collector's log count": (
        f"countIf(block_hash = '{C}' AND parent_hash = '{A}' AND log_count = 1) = 1"
    ),
}
for name, condition in block_checks.items():
    name = name.replace("'", "''")
    print(f"SELECT throwIf(NOT ({condition}), 'fct_execution_block_head: {name}') FROM fct_execution_block_head FINAL;")

transaction_checks = {
    "a transaction in two competing blocks keeps a row per block, copies collapse": (
        f"count() = 4 AND countIf(transaction_hash = '{T1}') = 2 AND countIf(transaction_hash = '{T2}') = 1"
    ),
    "a transaction takes its own block's outcome": (
        f"countIf(transaction_hash = '{T1}' AND block_hash = '{A}' AND success AND gas_used = 21000) = 1"
    ),
    "a transaction in a block without receipts has no outcome": (
        f"countIf(transaction_hash = '{T1}' AND block_hash = '{B}' AND success IS NULL AND gas_used IS NULL) = 1"
    ),
    "a failed contract creation keeps its address and outcome": (
        f"countIf(transaction_hash = '{T3}' AND NOT success AND gas_used = 60000 AND contract_address = '{CREATED}' "
        f"AND to_address IS NULL) = 1"
    ),
}
for name, condition in transaction_checks.items():
    name = name.replace("'", "''")
    print(
        f"SELECT throwIf(NOT ({condition}), 'fct_execution_transaction_head: {name}') "
        f"FROM fct_execution_transaction_head FINAL;"
    )

# Blocks 200 to 206: the canonical chain C, and orphaned blocks O202 on C201, O203 on C202, and O205 on C204 with
# O206 on O205. Cannon has every canonical block up to 206 but not 207, and no collector saw C206.
C = {n: h(f"{n - 200 + 1}") for n in range(199, 208)}
O = {202: "0x" + "02" * 32, 203: "0x" + "03" * 32, 205: "0x" + "05" * 32, 206: "0x" + "06" * 32}
O_PARENT = {202: C[201], 203: C[202], 205: C[204], 206: O[205]}
head_blocks = [(n, C[n], C[n - 1]) for n in range(200, 206)] + [(n, O[n], O_PARENT[n]) for n in O]
print("INSERT INTO head_execution_block VALUES " + ", ".join(
    f"(2000, {1700000000 + 12 * (n - 100)}, {n}, '{hash_}', NULL, 1, 36000000, 7, '{parent}', NULL, NULL, 0, 0, "
    f"'{GETH}', 'mainnet')"
    for n, hash_, parent in head_blocks) + ";")
print("""CREATE TABLE canonical_execution_block (
    updated_date_time DateTime, block_date_time DateTime64(3), block_number UInt64, block_hash FixedString(66),
    author Nullable(String), gas_used Nullable(UInt64), gas_limit UInt64, base_fee_per_gas Nullable(UInt64),
    parent_hash Nullable(FixedString(66)), meta_network_name LowCardinality(String)
) ENGINE = ReplacingMergeTree(updated_date_time) ORDER BY (meta_network_name, block_number, block_hash);""")
print("INSERT INTO canonical_execution_block VALUES " + ", ".join(
    f"(2000, {1700000000 + 12 * (n - 100)}, {n}, '{C[n]}', NULL, 1, 36000000, 7, '{C[n - 1]}', 'mainnet')"
    for n in range(200, 207)) + ";")

print(";\n".join(render("fct_execution_block_head", 1800000100, 200, 207)) + ";")
LATE = "0x" + "04" * 32
print(f"INSERT INTO head_execution_block VALUES (2001, {1700000000 + 12 * 104}, 204, '{LATE}', NULL, 1, 36000000, 7, "
      f"'{C[203]}', NULL, NULL, 0, 0, '{RETH}', 'mainnet');")
guard, insert = render("fct_execution_block", 1800000200, 200, 207)
print(guard + "; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }")
print("SELECT throwIf(count() != 0, 'fct_execution_block: wrote rows before Cannon had the range') FROM fct_execution_block;")
for statement in render("fct_execution_block", 1800000200, 200, 206):
    print(statement + ";")
for name in ["fct_execution_reorg_hourly", "fct_execution_reorg_daily"]:
    for statement in render(name, 1800000300, 200, 206):
        print(statement + ";")

status_checks = {
    "every height has its canonical block": "countIf(status = 'canonical') = 7",
    "each head block that lost its height is orphaned": (
        "countIf(status = 'orphaned') = 5 AND "
        + " AND ".join(f"countIf(block_hash = '{o}' AND status = 'orphaned') = 1" for o in O.values())
    ),
    "an orphan that lands after the head model passed its height still gets its status": (
        f"countIf(block_hash = '{LATE}' AND status = 'orphaned' AND collector_count = 1) = 1"
    ),
    "a canonical block no collector saw has no collectors": f"countIf(block_hash = '{C[206]}' AND collector_count = 0) = 1",
    "an orphaned block keeps its parent": f"countIf(block_hash = '{O[206]}' AND parent_hash = '{O[205]}') = 1",
}
for name, condition in status_checks.items():
    name = name.replace("'", "''")
    print(f"SELECT throwIf(NOT ({condition}), 'fct_execution_block: {name}') FROM fct_execution_block FINAL;")

for name in ["fct_execution_reorg_hourly", "fct_execution_reorg_daily"]:
    print(
        f"SELECT throwIf(NOT (sum(reorg_count) = 4 AND sumIf(reorg_count, depth = 1) = 3 "
        f"AND sumIf(reorg_count, depth = 2) = 1), '{name}: neighbouring reorgs count apart, by depth') FROM {name} FINAL;"
    )
