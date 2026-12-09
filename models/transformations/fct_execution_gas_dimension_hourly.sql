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
  backfill: "@every 5m"
tags:
  - hourly
  - execution
  - gas
  - glamsterdam
  - eip8037
dependencies:
  - "{{transformation}}.int_block_gas_dimension"
  - "{{transformation}}.int_execution_block_by_date"
---
-- Hourly EIP-8037 gas dimensions: how much of the gas target each dimension used, how often state bound
-- the block, and the state growth the hour paid for, annualised to compare with the 120 GiB a year the cost per
-- state byte was derived for at a 150M gas limit.
--
-- The utilisation and state figures cover the blocks with a gas split. no_split_block_count counts the blocks
-- whose tracing node reported no split, and annualised_state_bytes scales the split blocks' state bytes up to
-- all of the hour's blocks, so an hour with blocks missing a split is not understated.
--
-- The block range is widened to the whole hours it touches, using int_execution_block_by_date to find their
-- blocks, so the hour at the head is rewritten with its later blocks and the ReplacingMergeTree keeps the
-- latest row.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    period_bounds AS (
        SELECT
            toStartOfHour(min(block_date_time)) AS min_period,
            toStartOfHour(max(block_date_time)) AS max_period
        FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND block_number > 0
    ),
    block_range AS (
        SELECT
            min(block_number) AS min_block,
            max(block_number) AS max_block
        FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
        WHERE block_date_time >= (SELECT min_period FROM period_bounds)
            AND block_date_time < (SELECT max_period FROM period_bounds) + INTERVAL 1 HOUR
    ),
    blocks AS (
        SELECT *
        FROM {{ index .dep "{{transformation}}" "int_block_gas_dimension" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN (SELECT min_block FROM block_range) AND (SELECT max_block FROM block_range)
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toStartOfHour(b.block_date_time) AS hour_start_date_time,
    toUInt32(count()) AS block_count,
    toUInt32(countIf(b.split_transaction_count = 0)) AS no_split_block_count,
    toUInt32(countIf(b.bottleneck = 'state')) AS state_bottleneck_block_count,
    toUInt32(countIf(b.split_transaction_count > 0 AND NOT b.split_complete)) AS incomplete_split_block_count,
    toUInt32(countIf(b.split_complete AND NOT b.header_reconciles)) AS unreconciled_block_count,
    toUInt64(round(avg(b.gas_limit))) AS avg_gas_limit,
    sum(b.gas_used) AS gas_used,
    sumIf(b.execution_gas_used, b.split_transaction_count > 0) AS execution_gas_used,
    sumIf(b.state_gas_used, b.split_transaction_count > 0) AS state_gas_used,
    round(avgIf(b.execution_target_utilisation, b.split_transaction_count > 0), 6) AS avg_execution_target_utilisation,
    round(quantileIf(0.50)(b.execution_target_utilisation, b.split_transaction_count > 0), 6) AS p50_execution_target_utilisation,
    round(quantileIf(0.95)(b.execution_target_utilisation, b.split_transaction_count > 0), 6) AS p95_execution_target_utilisation,
    round(avgIf(b.state_target_utilisation, b.split_transaction_count > 0), 6) AS avg_state_target_utilisation,
    round(quantileIf(0.50)(b.state_target_utilisation, b.split_transaction_count > 0), 6) AS p50_state_target_utilisation,
    round(quantileIf(0.95)(b.state_target_utilisation, b.split_transaction_count > 0), 6) AS p95_state_target_utilisation,
    sumIf(b.state_bytes, b.split_transaction_count > 0) AS state_bytes,
    toUInt64(round(sumIf(b.state_bytes, b.split_transaction_count > 0) * count() / greatest(countIf(b.split_transaction_count > 0), 1) * 24 * 365)) AS annualised_state_bytes
FROM blocks AS b
WHERE b.block_date_time >= (SELECT min_period FROM period_bounds)
    AND b.block_date_time < (SELECT max_period FROM period_bounds) + INTERVAL 1 HOUR
GROUP BY hour_start_date_time
HAVING countIf(b.split_transaction_count > 0) > 0
SETTINGS parallel_distributed_insert_select = 0
