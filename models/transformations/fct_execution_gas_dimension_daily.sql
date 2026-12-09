---
table: fct_execution_gas_dimension_daily
type: incremental
interval:
  type: block
  max: 100000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1h"
  backfill: "@every 5m"
tags:
  - daily
  - execution
  - gas
  - glamsterdam
  - eip8037
dependencies:
  - "{{transformation}}.int_block_gas_dimension"
---
-- Daily EIP-8037 gas dimensions: how much of the gas target each dimension used, how often state bound
-- the block, and the state growth the day paid for, annualised to compare with the 120 GiB a year the cost
-- per state byte was derived for.
--
-- The block range is widened to the whole days it touches, so the day at the head is rewritten with its later
-- blocks and the ReplacingMergeTree keeps the latest row. A day holds at most 7200 blocks, which bounds the
-- block numbers read around the range.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    day_bounds AS (
        SELECT
            toDate(min(block_date_time)) AS min_day,
            toDate(max(block_date_time)) AS max_day
        FROM {{ index .dep "{{transformation}}" "int_block_gas_dimension" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
    ),
    blocks AS (
        SELECT *
        FROM {{ index .dep "{{transformation}}" "int_block_gas_dimension" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} - 7200 AND {{ .bounds.end }} + 7200
            AND toDate(block_date_time) BETWEEN (SELECT min_day FROM day_bounds) AND (SELECT max_day FROM day_bounds)
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toDate(b.block_date_time) AS day_start_date,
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
    sum(b.state_bytes) * 365 AS annualised_state_bytes
FROM blocks AS b
GROUP BY day_start_date
SETTINGS parallel_distributed_insert_select = 0
