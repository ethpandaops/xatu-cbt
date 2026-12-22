"""Check that fct_data_column_availability_by_slot_blob keeps no probe counts on blob indexes a recount drops, and
never zeroes a slot that fct_data_column_availability_by_slot has no row for.

Run from the repository root with
python3 scripts/test-data-column-availability-blob.py | clickhouse local --multiquery
"""

import re
from pathlib import Path

NAME = "fct_data_column_availability_by_slot_blob"
SOURCE = "fct_data_column_availability_by_slot"
DAY = 1799971200  # 2027-01-15 00:00:00 UTC
SLOT = DAY + 3600  # recounted, its blob count changes per column
EMPTIED = DAY + 3612  # recounted, its blob count falls to 0
UNSEEN = DAY + 3624  # stored, but the source has no row for it yet
OUTSIDE = DAY - 3 * 86400 + 3600  # stored, outside the recount window
COLUMNS = (0, 1)


def render(task):
    """One day of lookback in one-day chunks, the smallest window the template renders."""
    sql = Path(f"models/transformations/{NAME}.sql").read_text().split("---\n", 2)[2]
    body = re.search(r"{{- range \$i := until \$chunks }}\n(.*?){{- end }}", sql, re.S)[1]
    body = re.sub(r'{{ index \$\.dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r"\1", body)
    body = body.replace("`{{ $.self.database }}`.`{{ $.self.table }}`", NAME)
    body = body.replace("{{ $.task.start }}", str(task))
    statements = [
        body.replace("{{ mul (add $i 1) $chunk }}", str(i + 1)).replace("{{ mul $i $chunk }}", str(i)).rstrip()
        for i in range(2)
    ]
    if "{{" in "".join(statements):
        raise ValueError(f"{NAME} has template syntax this check cannot render")
    return "\n".join(statements)


def target():
    """The table as migration 026 creates it, with its sorting key, without the cluster or replication."""
    migration = Path(f"migrations/026_{NAME}.up.sql").read_text()
    ddl = re.split(rf"CREATE TABLE {NAME}_local on cluster '\{{cluster\}}' \(", migration, flags=re.I)[1]
    columns = re.split(r"\)\s*ENGINE", ddl)[0]
    version = re.search(r"ReplicatedReplacingMergeTree\([^)]*?`(\w+)`\s*\)", ddl, re.S)[1]
    partition = re.search(r"PARTITION BY (.+)", ddl)[1].strip()
    order = re.search(r"ORDER BY\s*(\(.*?\))", ddl, re.S)[1]
    return (f"CREATE TABLE {NAME} ({columns}) ENGINE=ReplacingMergeTree({version}) "
            f"PARTITION BY {partition} ORDER BY {order};")


def source_rows(written, slot_time, blob_counts, probes):
    """One row per column of the slot at slot_time. Column c has blob_counts[c] blobs and probes + c probes."""
    slot = (slot_time - DAY) // 12 + 5000
    return ", ".join(
        f"(fromUnixTimestamp({written}), {slot}, fromUnixTimestamp({slot_time}), {slot // 32}, "
        f"fromUnixTimestamp({slot_time}), {slot}, fromUnixTimestamp({slot_time}), {slot // 32}, "
        f"fromUnixTimestamp({slot_time}), {column}, {blob_counts[column]}, 100, {probes + column}, 0, 0, "
        f"{probes + column}, 10, 20, 30, 40, 50, 3, 2, 1)"
        for column in COLUMNS
    )


def store(slot_time):
    """Write the source's current rows of a slot into the table as an earlier run would have, one per blob."""
    print(f"INSERT INTO {NAME} SELECT updated_date_time, slot, slot_start_date_time, epoch, epoch_start_date_time, "
          "wallclock_request_slot, wallclock_request_slot_start_date_time, wallclock_request_epoch, "
          "wallclock_request_epoch_start_date_time, blob_index, column_index, blob_count, availability_pct, "
          "success_count, failure_count, missing_count, probe_count, min_response_time_ms, p50_response_time_ms, "
          "p95_response_time_ms, p99_response_time_ms, max_response_time_ms, unique_peer_count, unique_client_count, "
          f"unique_implementation_count FROM {SOURCE} FINAL ARRAY JOIN range(blob_count) AS blob_index "
          f"WHERE slot_start_date_time = fromUnixTimestamp({slot_time});")


def rows(slot_time, condition="1"):
    return f"{NAME} FINAL WHERE slot_start_date_time = fromUnixTimestamp({slot_time}) AND ({condition})"


def check(condition, message):
    print(f"SELECT throwIf(NOT ({condition}), '{message}');")


ZEROS = ("((availability_pct, success_count, failure_count, missing_count, probe_count, min_response_time_ms, "
         "p50_response_time_ms, p95_response_time_ms, p99_response_time_ms, max_response_time_ms, unique_peer_count, "
         "unique_client_count, unique_implementation_count) = (0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0))")

print(target())
print(
    f"CREATE TABLE {SOURCE} (updated_date_time DateTime, slot UInt32, slot_start_date_time DateTime, epoch UInt32, "
    "epoch_start_date_time DateTime, wallclock_request_slot UInt32, wallclock_request_slot_start_date_time DateTime, "
    "wallclock_request_epoch UInt32, wallclock_request_epoch_start_date_time DateTime, column_index UInt64, "
    "blob_count UInt16, availability_pct Float64, success_count UInt32, failure_count UInt32, missing_count UInt32, "
    "probe_count UInt32, min_response_time_ms UInt32, p50_response_time_ms UInt32, p95_response_time_ms UInt32, "
    "p99_response_time_ms UInt32, max_response_time_ms UInt32, unique_peer_count UInt32, unique_client_count UInt32, "
    "unique_implementation_count UInt32) ENGINE=ReplacingMergeTree(updated_date_time) "
    "ORDER BY (slot_start_date_time, column_index);"
)

# Stored rows the recounts must leave alone: one slot outside the window, and one inside it that the source lost,
# as when a lagging replica has not received a new slot's row yet.
print(f"INSERT INTO {SOURCE} VALUES {source_rows(DAY - 3 * 86400, OUTSIDE, (10, 10), 7)};")
print(f"INSERT INTO {SOURCE} VALUES {source_rows(DAY + 3600, UNSEEN, (4, 4), 9)};")
store(OUTSIDE)
store(UNSEEN)
print(f"TRUNCATE TABLE {SOURCE};")
print(f"INSERT INTO {SOURCE} VALUES {source_rows(DAY - 3 * 86400, OUTSIDE, (10, 10), 7)};")

# First recount: both recounted slots have ten blobs in every column.
print(f"INSERT INTO {SOURCE} VALUES {source_rows(DAY + 7200, SLOT, (10, 10), 4)};")
print(f"INSERT INTO {SOURCE} VALUES {source_rows(DAY + 7200, EMPTIED, (10, 10), 4)};")
print(render(DAY + 7200) + ";")
check(f"(SELECT count() FROM {rows(SLOT)}) = 20 AND (SELECT count() FROM {rows(EMPTIED)}) = 20",
      "The first recount must write ten blobs per column")

# Column 0 falls to five blobs and column 1 keeps ten. The other slot falls to none.
print(f"INSERT INTO {SOURCE} VALUES {source_rows(DAY + 14400, SLOT, (5, 10), 6)};")
print(f"INSERT INTO {SOURCE} VALUES {source_rows(DAY + 14400, EMPTIED, (0, 0), 6)};")
print(render(DAY + 14400) + ";")
check(f"(SELECT count() FROM {rows(SLOT, 'probe_count > 0 AND blob_index >= blob_count')}) = 0",
      "Blob indexes the recount dropped must not keep probe counts")
check(f"(SELECT groupArray((column_index, blob_count, n)) FROM (SELECT column_index, blob_count, count() AS n "
      f"FROM {rows(SLOT)} GROUP BY column_index, blob_count ORDER BY column_index)) = "
      "[(toUInt64(0), toUInt16(5), toUInt64(10)), (toUInt64(1), toUInt16(10), toUInt64(10))]",
      "Each column must carry its own new blob_count on all ten indexes")
check(f"(SELECT countIf(NOT {ZEROS}) FROM {rows(SLOT, 'column_index = 0 AND blob_index >= 5')}) = 0",
      "Dropped blob indexes must hold zeros in every count")
check(f"(SELECT countIf(probe_count = 6 + column_index) FROM {rows(SLOT, 'blob_index < blob_count')}) = 15",
      "Blob indexes below the new count must carry the recounted probes of their column")
check(f"(SELECT count() FROM {rows(SLOT, 'blob_index >= 5 AND column_index = 0')} "
      f"AND (slot, epoch, wallclock_request_slot) = (5300, 165, 5300) "
      f"AND epoch_start_date_time = fromUnixTimestamp({SLOT})) = 5",
      "Dropped blob indexes must keep their stored slot and epoch")
check(f"(SELECT countIf(blob_count = 0 AND {ZEROS}) FROM {rows(EMPTIED)}) = 20",
      "A slot whose blob count falls to 0 must keep no probe counts on any index")
check(f"(SELECT countIf(probe_count = 9 + column_index AND blob_count = 4) FROM {rows(UNSEEN)}) = 8",
      "A slot the source has no row for must stay as it is")

# Column 0 rises back to ten: its dropped indexes carry probes again.
print(f"INSERT INTO {SOURCE} VALUES {source_rows(DAY + 21600, SLOT, (10, 10), 8)};")
print(render(DAY + 21600) + ";")
check(f"(SELECT countIf(probe_count = 8 + column_index AND blob_count = 10) FROM {rows(SLOT)}) = 20",
      "Blob indexes that come back must carry probes again")

check(f"(SELECT countIf(probe_count = 7 + column_index AND blob_count = 10) FROM {rows(OUTSIDE)}) = 20",
      "Slots outside the recount window must stay as they are")
print("SELECT 'by_slot_blob fixtures passed';")
