"""Check that int_transaction_call_frame_opcode_gas reads only the latest write of a reprocessed transaction.

Run from the repository root with
python3 scripts/test-call-frame-opcode-gas.py | clickhouse local --multiquery
"""

import re
from pathlib import Path

NAME = "int_transaction_call_frame_opcode_gas"
SOURCE = "canonical_execution_transaction_structlog_agg"
WRAPPED = 2**64 - 88620


def render():
    sql = Path(f"models/transformations/{NAME}.sql").read_text().split("---\n", 2)[2]
    sql = re.sub(r'{{ index \.dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r"\1", sql)
    for template, value in {
        "`{{ .self.database }}`.`{{ .self.table }}`": NAME,
        "{{ .task.start }}": "1000",
        "{{ .bounds.start }}": "100",
        "{{ .bounds.end }}": "199",
        "{{ .env.NETWORK }}": "hoodi",
    }.items():
        sql = sql.replace(template, value)
    if "{{" in sql:
        raise ValueError(f"{NAME} has template syntax this check cannot render")
    return sql.rstrip().rstrip(";") + ";"


def row(written, transaction, frame, operation, gas):
    return f"(fromUnixTimestamp({written}), 100, '{transaction}', 0, {frame}, '{operation}', 1, {gas}, {gas}, 'hoodi')"


def check(condition, message):
    print(f"SELECT throwIf(NOT ({condition}), '{message}');")


COLUMNS = ("memory_words_sum_before", "memory_words_sum_after", "memory_words_sq_sum_before",
           "memory_words_sq_sum_after", "memory_expansion_gas", "cold_access_count", "error_count")
print(f"CREATE TABLE {SOURCE} (updated_date_time DateTime, block_number UInt64, transaction_hash String, "
      "transaction_index UInt32, call_frame_id UInt32, operation String, opcode_count UInt64, gas UInt64, "
      "gas_cumulative UInt64, state_gas Nullable(UInt64), meta_network_name String, "
      + ", ".join(f"{column} UInt64 DEFAULT 0" for column in COLUMNS)
      + ") ENGINE=MergeTree ORDER BY block_number;")
print(f"CREATE TABLE {NAME} ENGINE=Memory AS SELECT updated_date_time, block_number, transaction_hash, "
      "transaction_index, call_frame_id, operation AS opcode, opcode_count AS count, gas, gas_cumulative, state_gas, "
      + ", ".join(COLUMNS) + f", meta_network_name FROM {SOURCE};")

# 0xa was written twice: the first write has a wrapped gas value, and a frame the second one does not have.
rows = [
    row(10, "0xa", 0, "", 5), row(10, "0xa", 0, "CALL", WRAPPED), row(10, "0xa", 0, "SSTORE", 108020),
    row(10, "0xa", 1, "", 3), row(10, "0xa", 1, "ADD", 3),
    row(20, "0xa", 0, "", 5), row(20, "0xa", 0, "CALL", 9300), row(20, "0xa", 0, "SSTORE", 10100),
    row(10, "0xb", 0, "", 3), row(10, "0xb", 0, "ADD", 3), row(10, "0xb", 1, "", 6), row(10, "0xb", 1, "MUL", 5),
]
print(f"INSERT INTO {SOURCE} (updated_date_time, block_number, transaction_hash, transaction_index, call_frame_id, "
      f"operation, opcode_count, gas, gas_cumulative, meta_network_name) VALUES {', '.join(rows)};")
print(render())

STORED = f"(SELECT arraySort(groupArray((transaction_hash, call_frame_id, opcode, gas))) FROM {NAME}"
check(f"{STORED} WHERE transaction_hash = '0xa') = [('0xa', 0, 'CALL', 9300), ('0xa', 0, 'SSTORE', 10100)]",
      "A reprocessed transaction must keep only its latest write")
check(f"{STORED} WHERE transaction_hash = '0xb') = [('0xb', 0, 'ADD', 3), ('0xb', 1, 'MUL', 5)]",
      "A transaction written once must keep every opcode row")
print("SELECT 'call frame opcode gas fixtures passed';")
