---
table: fct_execution_gas_dimension_hourly
type: incremental
interval:
  type: block
  max: 10000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 5m"
  backfill: "@every 1m"
tags:
  - hourly
  - execution
  - gas
  - glamsterdam
  - eip8037
dependencies:
  - "{{transformation}}.int_block_gas_dimension"
---
-- Hourly EIP-8037 gas dimensions: how much of the gas target each dimension used, how often state bound
-- the block, and how many new state bytes the hour paid for.
--
-- The block range is widened to the whole hours it touches, so an hour at the head is rewritten with its
-- later blocks and the ReplacingMergeTree keeps the latest row. An hour holds at most 300 blocks, which bounds
-- the block numbers read around the range.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    hour_bounds AS (
        SELECT
            toStartOfHour(min(block_date_time)) AS min_hour,
            toStartOfHour(max(block_date_time)) AS max_hour
        FROM {{ index .dep "{{transformation}}" "int_block_gas_dimension" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
    ),
    blocks AS (
        SELECT *
        FROM {{ index .dep "{{transformation}}" "int_block_gas_dimension" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} - 300 AND {{ .bounds.end }} + 300
            AND block_date_time >= (SELECT min_hour FROM hour_bounds)
            AND block_date_time < (SELECT max_hour FROM hour_bounds) + INTERVAL 1 HOUR
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toStartOfHour(b.block_date_time) AS hour_start_date_time,
    toUInt32(count()) AS block_count,
    toUInt32(countIf(b.bottleneck = 'state')) AS state_bottleneck_block_count,
    toUInt32(countIf(NOT b.split_complete)) AS incomplete_split_block_count,
    toUInt32(countIf(b.split_complete AND NOT b.header_reconciles)) AS unreconciled_block_count,
    toUInt64(round(avg(b.gas_limit))) AS avg_gas_limit,
    sum(b.gas_used) AS gas_used,
    sum(b.execution_gas_used) AS execution_gas_used,
    sum(b.state_gas_used) AS state_gas_used,
    round(avg(b.execution_target_utilisation), 6) AS avg_execution_target_utilisation,
    round(quantile(0.50)(b.execution_target_utilisation), 6) AS p50_execution_target_utilisation,
    round(quantile(0.95)(b.execution_target_utilisation), 6) AS p95_execution_target_utilisation,
    round(avg(b.state_target_utilisation), 6) AS avg_state_target_utilisation,
    round(quantile(0.50)(b.state_target_utilisation), 6) AS p50_state_target_utilisation,
    round(quantile(0.95)(b.state_target_utilisation), 6) AS p95_state_target_utilisation,
    sum(b.state_bytes) AS state_bytes,
    sum(b.state_bytes) * 24 * 365 AS annualised_state_bytes
FROM blocks AS b
GROUP BY hour_start_date_time
SETTINGS parallel_distributed_insert_select = 0
