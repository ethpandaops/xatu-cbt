---
table: fct_data_column_availability_by_slot_blob
type: scheduled
schedule: "@every 6h"
tags:
  - slot
  - blob
  - data_column
  - peerdas
  - custody
dependencies:
  - "{{transformation}}.fct_data_column_availability_by_slot"
---
-- fct_data_column_availability_by_slot repeated once per blob index. Recounts the same window as that table, with
-- the same chunks, every 6 hours.
--
-- A recount can lower a slot's blob_count, for example once its blob submitters are rebuilt. The blob indexes stored
-- at or above the new count are then no longer written, so each chunk rewrites them with the new blob_count and zero
-- counts, as other recounted models do with keys that drop out. Rows with blob_index >= blob_count hold no probes. A
-- slot and column with no fct_data_column_availability_by_slot row is left as it is, so a replica that has not
-- received a new slot yet cannot zero it.
{{- $days := atoi (default "19" .env.DATA_COLUMN_AVAILABILITY_LOOKBACK_DAYS) }}
{{- $chunk := atoi (default "1" .env.DATA_COLUMN_AVAILABILITY_CHUNK_DAYS) }}
{{- /* Windows over 400 days (tests run with 3650) default to 10 statements instead of one per day */ -}}
{{- if and (not .env.DATA_COLUMN_AVAILABILITY_CHUNK_DAYS) (gt $days 400) }}{{ $chunk = div $days 10 }}{{ end }}
{{- $chunks := int (div (add $days $chunk) $chunk) }}
{{- range $i := until $chunks }}
INSERT INTO `{{ $.self.database }}`.`{{ $.self.table }}`
SELECT
    fromUnixTimestamp({{ $.task.start }}) as updated_date_time,
    slot,
    slot_start_date_time,
    epoch,
    epoch_start_date_time,
    wallclock_request_slot,
    wallclock_request_slot_start_date_time,
    wallclock_request_epoch,
    wallclock_request_epoch_start_date_time,
    blob_index,
    column_index,
    blob_count,
    availability_pct,
    success_count,
    failure_count,
    missing_count,
    probe_count,
    min_response_time_ms,
    p50_response_time_ms,
    p95_response_time_ms,
    p99_response_time_ms,
    max_response_time_ms,
    unique_peer_count,
    unique_client_count,
    unique_implementation_count
FROM (
    SELECT
        slot,
        slot_start_date_time,
        epoch,
        epoch_start_date_time,
        wallclock_request_slot,
        wallclock_request_slot_start_date_time,
        wallclock_request_epoch,
        wallclock_request_epoch_start_date_time,
        column_index,
        blob_count,
        availability_pct,
        success_count,
        failure_count,
        missing_count,
        probe_count,
        min_response_time_ms,
        p50_response_time_ms,
        p95_response_time_ms,
        p99_response_time_ms,
        max_response_time_ms,
        unique_peer_count,
        unique_client_count,
        unique_implementation_count
    FROM {{ index $.dep "{{transformation}}" "fct_data_column_availability_by_slot" "helpers" "from" }} FINAL
    WHERE slot_start_date_time >= toStartOfDay(fromUnixTimestamp({{ $.task.start }})) + INTERVAL 1 DAY - INTERVAL {{ mul (add $i 1) $chunk }} DAY
        AND slot_start_date_time < toStartOfDay(fromUnixTimestamp({{ $.task.start }})) + INTERVAL 1 DAY - INTERVAL {{ mul $i $chunk }} DAY
)
ARRAY JOIN range(toUInt16(blob_count)) AS blob_index;

INSERT INTO `{{ $.self.database }}`.`{{ $.self.table }}`
SELECT
    fromUnixTimestamp({{ $.task.start }}) as updated_date_time,
    o.slot AS slot,
    o.slot_start_date_time AS slot_start_date_time,
    o.epoch AS epoch,
    o.epoch_start_date_time AS epoch_start_date_time,
    o.wallclock_request_slot AS wallclock_request_slot,
    o.wallclock_request_slot_start_date_time AS wallclock_request_slot_start_date_time,
    o.wallclock_request_epoch AS wallclock_request_epoch,
    o.wallclock_request_epoch_start_date_time AS wallclock_request_epoch_start_date_time,
    o.blob_index AS blob_index,
    o.column_index AS column_index,
    s.blob_count AS blob_count,
    0 AS availability_pct,
    0 AS success_count,
    0 AS failure_count,
    0 AS missing_count,
    0 AS probe_count,
    0 AS min_response_time_ms,
    0 AS p50_response_time_ms,
    0 AS p95_response_time_ms,
    0 AS p99_response_time_ms,
    0 AS max_response_time_ms,
    0 AS unique_peer_count,
    0 AS unique_client_count,
    0 AS unique_implementation_count
FROM (
    SELECT
        slot_start_date_time,
        blob_index,
        column_index,
        any(slot) AS slot,
        any(epoch) AS epoch,
        any(epoch_start_date_time) AS epoch_start_date_time,
        any(wallclock_request_slot) AS wallclock_request_slot,
        any(wallclock_request_slot_start_date_time) AS wallclock_request_slot_start_date_time,
        any(wallclock_request_epoch) AS wallclock_request_epoch,
        any(wallclock_request_epoch_start_date_time) AS wallclock_request_epoch_start_date_time
    FROM `{{ $.self.database }}`.`{{ $.self.table }}`
    WHERE slot_start_date_time >= toStartOfDay(fromUnixTimestamp({{ $.task.start }})) + INTERVAL 1 DAY - INTERVAL {{ mul (add $i 1) $chunk }} DAY
        AND slot_start_date_time < toStartOfDay(fromUnixTimestamp({{ $.task.start }})) + INTERVAL 1 DAY - INTERVAL {{ mul $i $chunk }} DAY
    GROUP BY slot_start_date_time, blob_index, column_index
) AS o
GLOBAL INNER JOIN (
    SELECT slot_start_date_time, column_index, blob_count
    FROM {{ index $.dep "{{transformation}}" "fct_data_column_availability_by_slot" "helpers" "from" }} FINAL
    WHERE slot_start_date_time >= toStartOfDay(fromUnixTimestamp({{ $.task.start }})) + INTERVAL 1 DAY - INTERVAL {{ mul (add $i 1) $chunk }} DAY
        AND slot_start_date_time < toStartOfDay(fromUnixTimestamp({{ $.task.start }})) + INTERVAL 1 DAY - INTERVAL {{ mul $i $chunk }} DAY
) AS s ON s.slot_start_date_time = o.slot_start_date_time AND s.column_index = o.column_index
WHERE o.blob_index >= s.blob_count;
{{- end }}
