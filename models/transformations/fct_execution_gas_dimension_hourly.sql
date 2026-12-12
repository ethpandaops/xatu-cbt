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
-- whose tracing node reported no split. annualised_state_bytes is the average state bytes of a split block
-- times the hour's blocks from int_execution_block_by_date, traced or not, scaled to a year by the hour's elapsed
-- time, so an hour with blocks missing a split or a trace, or the hour still in progress, is not understated. On
-- the fork hour, or one traced only in part, it is the split blocks' rate over the whole hour, not state_bytes
-- annualised.
-- An hour whose traced blocks all lack a split, such as one before the fork or one traced by a node without
-- the EIP-8037 fields, still has a row, with no_split_block_count equal to block_count and zeros in the
-- utilisation and state figures, which mean no data rather than measured zeros. Blocks Cannon has not traced
-- at all have no row in int_block_gas_dimension, so an hour without any traced block has no row.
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
    latest_block AS (
        SELECT max(block_date_time) AS latest_block_date_time
        FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
        WHERE block_date_time >= (SELECT max_period FROM period_bounds)
    ),
    period_blocks AS (
        SELECT
            toStartOfHour(block_date_time) AS period_start,
            count() AS period_block_count,
            if(
                toDateTime(period_start) + 3600 <= (SELECT latest_block_date_time FROM latest_block),
                3600,
                least(3600, dateDiff('second', toDateTime(period_start), max(block_date_time)) + 12)
            ) AS period_seconds
        FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
        WHERE block_date_time >= (SELECT min_period FROM period_bounds)
            AND block_date_time < (SELECT max_period FROM period_bounds) + INTERVAL 1 HOUR
            AND block_number > 0
        GROUP BY period_start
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
    if(countIf(b.split_transaction_count > 0) = 0, 0, round(avgIf(b.execution_target_utilisation, b.split_transaction_count > 0), 6)) AS avg_execution_target_utilisation,
    if(countIf(b.split_transaction_count > 0) = 0, 0, round(quantileIf(0.50)(b.execution_target_utilisation, b.split_transaction_count > 0), 6)) AS p50_execution_target_utilisation,
    if(countIf(b.split_transaction_count > 0) = 0, 0, round(quantileIf(0.95)(b.execution_target_utilisation, b.split_transaction_count > 0), 6)) AS p95_execution_target_utilisation,
    if(countIf(b.split_transaction_count > 0) = 0, 0, round(avgIf(b.state_target_utilisation, b.split_transaction_count > 0), 6)) AS avg_state_target_utilisation,
    if(countIf(b.split_transaction_count > 0) = 0, 0, round(quantileIf(0.50)(b.state_target_utilisation, b.split_transaction_count > 0), 6)) AS p50_state_target_utilisation,
    if(countIf(b.split_transaction_count > 0) = 0, 0, round(quantileIf(0.95)(b.state_target_utilisation, b.split_transaction_count > 0), 6)) AS p95_state_target_utilisation,
    sumIf(b.state_bytes, b.split_transaction_count > 0) AS state_bytes,
    toUInt64(round(sumIf(b.state_bytes, b.split_transaction_count > 0) * any(p.period_block_count) / greatest(countIf(b.split_transaction_count > 0), 1) * 31536000 / any(p.period_seconds))) AS annualised_state_bytes
FROM blocks AS b
GLOBAL INNER JOIN period_blocks AS p ON p.period_start = toStartOfHour(b.block_date_time)
WHERE b.block_date_time >= (SELECT min_period FROM period_bounds)
    AND b.block_date_time < (SELECT max_period FROM period_bounds) + INTERVAL 1 HOUR
GROUP BY hour_start_date_time
SETTINGS parallel_distributed_insert_select = 0
