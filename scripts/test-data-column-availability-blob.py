"""Check that fct_data_column_availability_by_slot_blob keeps no probe counts on blob indexes a recount drops.

Run from the repository root with
python3 scripts/test-data-column-availability-blob.py | clickhouse local --multiquery
"""

import re
from pathlib import Path

NAME = "fct_data_column_availability_by_slot_blob"
SOURCE = "fct_data_column_availability_by_slot"
DAY = 1799971200  # 2027-01-15 00:00:00 UTC
SLOT_TIME = DAY + 3600
OLD_SLOT_TIME = DAY - 3 * 86400 + 3600


def render(task):
    """One day of lookback in one-day chunks, the smallest window the template renders."""
    sql = Path(f"models/transformations/{NAME}.sql").read_text().split("---\n", 2)[2]
    body = re.search(r"{{- range \$i := until \$chunks }}\n(.*?){{- end }}", sql, re.S)[1]
    body = re.sub(r'{{ index \$\.dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r"\1", body)
    body = body.replace("`{{ $.self.database }}`.`{{ $.self.table }}`", NAME)
    body = body.replace("{{ $.task.start }}", str(task))
    statements = []
    for i in range(2):
        chunk = body.replace("{{ mul (add $i 1) $chunk }}", str(i + 1)).replace("{{ mul $i $chunk }}", str(i))
        statements.append(chunk.rstrip())
    if "{{" in "".join(statements):
        raise ValueError(f"{NAME} has template syntax this check cannot render")
    return "\n".join(statements)


def target():
    """The table as the migrations create it, without the cluster."""
    marker = f"CREATE TABLE {NAME}_local on cluster '{{cluster}}' ("
    migration = next(t for t in (p.read_text() for p in Path("migrations").glob("*.up.sql")) if marker in t)
    columns = re.split(r"\)\s*ENGINE", migration.split(marker, 1)[1])[0]
    return f"CREATE TABLE {NAME} ({columns}) ENGINE=ReplacingMergeTree(updated_date_time) ORDER BY (slot_start_date_time, blob_index, column_index);"


def source_rows(written, slot_time, slot, blob_count, probes):
    """Two columns of one slot, with column 1 probed one more time than column 0."""
    return ", ".join(
        f"(fromUnixTimestamp({written}), {slot}, fromUnixTimestamp({slot_time}), {slot // 32}, "
        f"fromUnixTimestamp({slot_time}), {slot}, fromUnixTimestamp({slot_time}), {slot // 32}, "
        f"fromUnixTimestamp({slot_time}), {column}, {blob_count}, 100, {probes + column}, 0, 0, "
        f"{probes + column}, 10, 20, 30, 40, 50, 3, 2, 1)"
        for column in (0, 1)
    )


def check(condition, message):
    print(f"SELECT throwIf(NOT ({condition}), '{message}');")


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

# A slot outside the window still has ten blobs stored, which no run may touch.
print(f"INSERT INTO {SOURCE} VALUES {source_rows(DAY - 3 * 86400, OLD_SLOT_TIME, 300, 10, 7)};")
print(f"INSERT INTO {NAME} SELECT updated_date_time, slot, slot_start_date_time, epoch, epoch_start_date_time, "
      "wallclock_request_slot, wallclock_request_slot_start_date_time, wallclock_request_epoch, "
      "wallclock_request_epoch_start_date_time, blob_index, column_index, blob_count, availability_pct, success_count, "
      "failure_count, missing_count, probe_count, min_response_time_ms, p50_response_time_ms, p95_response_time_ms, "
      "p99_response_time_ms, max_response_time_ms, unique_peer_count, unique_client_count, unique_implementation_count "
      f"FROM {SOURCE} ARRAY JOIN range(blob_count) AS blob_index;")

# First recount: the slot has ten blobs.
print(f"INSERT INTO {SOURCE} VALUES {source_rows(DAY + 7200, SLOT_TIME, 1000, 10, 4)};")
print(render(DAY + 7200) + ";")
check(f"(SELECT count() FROM {NAME} FINAL WHERE slot = 1000) = 20", "The first recount must write ten blobs per column")

# The slot's blob count falls to five, as when its blob submitters are rebuilt.
print(f"INSERT INTO {SOURCE} VALUES {source_rows(DAY + 14400, SLOT_TIME, 1000, 5, 6)};")
print(render(DAY + 14400) + ";")
check(f"(SELECT count() FROM {NAME} FINAL WHERE slot = 1000 AND probe_count > 0 AND blob_index >= 5) = 0",
      "Blob indexes the recount dropped must not keep probe counts")
check(f"(SELECT count() FROM {NAME} FINAL WHERE slot = 1000 AND blob_count != 5) = 0",
      "Every row of the slot must carry the new blob_count of the slot")
check(f"(SELECT countIf(blob_index >= 5 AND (availability_pct, success_count, failure_count, missing_count, "
      "min_response_time_ms, p50_response_time_ms, p95_response_time_ms, p99_response_time_ms, max_response_time_ms, "
      f"unique_peer_count, unique_client_count, unique_implementation_count) != (0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)) "
      f"FROM {NAME} FINAL WHERE slot = 1000) = 0",
      "Dropped blob indexes must hold zeros in every count")
check(f"(SELECT groupArray((blob_index, column_index, probe_count)) FROM (SELECT blob_index, column_index, probe_count "
      f"FROM {NAME} FINAL WHERE slot = 1000 AND blob_index < 5 ORDER BY blob_index, column_index)) = "
      "arrayFlatten(arrayMap(b -> [(toUInt16(b), toUInt64(0), toUInt32(6)), (toUInt16(b), toUInt64(1), toUInt32(7))], range(5)))",
      "The remaining blob indexes must carry the recounted probes of their column")
check(f"(SELECT uniqExact(slot) FROM {NAME} FINAL WHERE slot = 1000 AND epoch = 31 AND slot_start_date_time = "
      f"fromUnixTimestamp({SLOT_TIME})) = 1", "Dropped blob indexes must keep their slot and epoch")

# The count rises back to ten: the dropped indexes carry probes again.
print(f"INSERT INTO {SOURCE} VALUES {source_rows(DAY + 21600, SLOT_TIME, 1000, 10, 8)};")
print(render(DAY + 21600) + ";")
check(f"(SELECT countIf(probe_count = 8 + column_index AND blob_count = 10) FROM {NAME} FINAL WHERE slot = 1000) = 20",
      "Blob indexes that come back must carry probes again")

check(f"(SELECT countIf(probe_count = 7 + column_index AND blob_count = 10) FROM {NAME} FINAL WHERE slot = 300) = 20",
      "Slots outside the recount window must stay as they are")
print("SELECT 'by_slot_blob fixtures passed';")
