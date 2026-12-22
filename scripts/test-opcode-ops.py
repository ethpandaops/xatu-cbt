"""Check which blocks without opcode rows fct_opcode_ops_hourly and fct_opcode_ops_daily count as zero opcodes.

Run from the repository root with
python3 scripts/test-opcode-ops.py | clickhouse local --multiquery
"""

import re
from pathlib import Path

START = 1_800_000_000 // 86400 * 86400
OPCODES, EMPTY, ZERO, MISSING, PARTIAL, STALE = "opcodes", "empty", "zero", "missing", "partial", "stale"

# (seconds since the previous block, what is known about the block, opcodes)
BLOCKS = [
    (0, ZERO, 0),  # the day before has no opcode data
    (12, ZERO, 0),
    (86388, MISSING, 0),  # gas used, no trace
    (12, OPCODES, 1200),
    (12, ZERO, 0),  # two traced plain transfers
    (24, OPCODES, 2400),  # after a missed slot
    (12, MISSING, 0),
    (12, OPCODES, 1200),
    (12, PARTIAL, 0),  # one of its two transactions has no trace
    (12, STALE, 0),  # the trace has opcodes that int_block_opcode_gas is missing
    (12, EMPTY, 0),
    (12, OPCODES, 1200),
    (12, ZERO, 0),  # after the last block with opcodes, and after the end of the run
]
FIRST = 100
BOUNDS_END = FIRST + len(BLOCKS) - 2
COUNTED = {OPCODES, EMPTY, ZERO}


def render(name):
    sql = Path(f"models/transformations/{name}.sql").read_text().split("---\n", 2)[2]
    sql = re.sub(r'{{ index \.dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r"\1", sql)
    for template, value in {
        "`{{ .self.database }}`.`{{ .self.table }}`": name,
        "{{ .task.start }}": "1000",
        "{{ .bounds.start }}": str(FIRST),
        "{{ .bounds.end }}": str(BOUNDS_END),
        "{{ .env.NETWORK }}": "hoodi",
    }.items():
        sql = sql.replace(template, value)
    if "{{" in sql:
        raise ValueError(f"{name} has template syntax this check cannot render")
    return sql.rstrip().rstrip(";") + ";"


def check(condition, message):
    print(f"SELECT throwIf(NOT ({condition}), '{message}');")


def insert(table, columns, rows):
    print(f"INSERT INTO {table} ({columns}) VALUES {', '.join(rows)};")


print("CREATE TABLE int_execution_block_by_date (block_number UInt64, block_date_time DateTime64(3)) "
      "ENGINE=ReplacingMergeTree ORDER BY block_number;")
print("CREATE TABLE int_block_opcode_gas (block_number UInt64, opcode String, count UInt64, gas UInt64) "
      "ENGINE=ReplacingMergeTree ORDER BY (block_number, opcode);")
print("CREATE TABLE canonical_execution_block (block_number UInt64, gas_used Nullable(UInt64), "
      "meta_network_name String) ENGINE=ReplacingMergeTree ORDER BY (block_number, meta_network_name);")
print("CREATE TABLE canonical_execution_transaction (block_number UInt64, transaction_hash String, "
      "meta_network_name String) ENGINE=MergeTree ORDER BY block_number;")
print("CREATE TABLE canonical_execution_transaction_structlog_agg (updated_date_time DateTime, block_number UInt64, "
      "transaction_hash String, operation String, opcode_count UInt64, meta_network_name String) "
      "ENGINE=MergeTree ORDER BY block_number;")

time, dates, opcodes, headers, transactions, traces = START - 86400, [], [], [], [], []
for number, (gap, kind, count) in enumerate(BLOCKS, FIRST):
    time += gap
    dates.append(f"({number}, fromUnixTimestamp({time}))")
    headers.append(f"({number}, {0 if kind == EMPTY else 42000}, 'hoodi')")
    if kind == EMPTY:
        continue
    transactions += [f"({number}, '{number}{tx}', 'hoodi')" for tx in "ab"]
    if kind == OPCODES:
        opcodes += [f"({number}, 'ADD', {count // 2}, 9)", f"({number}, 'MUL', {count // 2}, 9)"]
    traced = {MISSING: "", PARTIAL: "a"}.get(kind, "ab")
    summary = count // 2 if kind == OPCODES else 7 if kind == STALE else 0
    # Every transaction was traced twice, so a reprocessed one must not count as two.
    traces += [f"({write}, {number}, '{number}{tx}', '', {summary}, 'hoodi')" for tx in traced for write in (10, 20)]
insert("int_execution_block_by_date", "block_number, block_date_time", dates)
insert("int_block_opcode_gas", "block_number, opcode, count, gas", opcodes)
insert("canonical_execution_block", "block_number, gas_used, meta_network_name", headers)
insert("canonical_execution_transaction", "block_number, transaction_hash, meta_network_name", transactions)
insert("canonical_execution_transaction_structlog_agg",
       "updated_date_time, block_number, transaction_hash, operation, opcode_count, meta_network_name", traces)

# A run rewrites every period it touches in full, so the block after its end counts too.
expected = [(gap, count) for gap, kind, count in BLOCKS[2:] if kind in COUNTED]
seconds, total = sum(gap for gap, _ in expected), sum(count for _, count in expected)
running = [sum(c for _, c in expected[: i + 1]) / sum(g for g, _ in expected[: i + 1]) for i in range(len(expected))]
moving_average = sum(running) / len(running)

for name, column in (("fct_opcode_ops_hourly", "hour_start_date_time"), ("fct_opcode_ops_daily", "day_start_date")):
    statistics = ", ".join(f"{s}_ops Float32" for s in (
        "avg", "min", "max", "p05", "p50", "p95", "stddev", "upper_band", "lower_band", "moving_avg"))
    print(f"CREATE TABLE {name} (updated_date_time DateTime, {column} {'Date' if 'day' in column else 'DateTime'}, "
          f"block_count UInt32, total_opcode_count UInt64, total_gas UInt64, total_seconds UInt32, {statistics}) "
          "ENGINE=Memory;")
    print(render(name))
    check(f"(SELECT count() FROM {name}) = 1", f"{name}: a period without opcode data must have no row")
    check(f"(SELECT (block_count, total_seconds, total_opcode_count) FROM {name}) = ({len(expected)}, {seconds}, {total})",
          f"{name}: a block traced without opcodes counts as zero with its time, and one without a full trace is left out")
    check(f"(SELECT min_ops FROM {name}) = 0", f"{name}: a block traced without opcodes must reach the statistics")
    check(f"(SELECT abs(moving_avg_ops - {moving_average}) < 0.001 FROM {name})",
          f"{name}: the moving average must be opcodes over seconds in its window")
print("SELECT 'opcode ops fixtures passed';")
