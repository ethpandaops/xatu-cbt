---
table: fct_opcode_ops_hourly
type: incremental
interval:
  type: block
  max: 1000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 5m"
tags:
  - hourly
  - execution
  - opcode
  - gas
dependencies:
  - "{{external}}.canonical_execution_block"
  - "{{external}}.canonical_execution_transaction"
  - "{{external}}.canonical_execution_transaction_structlog_agg"
  - "{{transformation}}.int_block_opcode_gas"
  - "{{transformation}}.int_execution_block_by_date"
---
-- Hourly aggregation of opcode execution rate (ops/sec).
-- Uses actual block time gaps instead of assumed 12-second slots for accurate ops/sec calculation.
-- Computes percentiles, Bollinger bands, and 6-hour moving averages across all blocks in each hour.
-- The scan reaches back one window before the first hour so the moving average covers the full 6 hours.
--
-- This query expands the block range to complete hour boundaries to handle partial
-- hour aggregations at the head of incremental processing. For example, if we process
-- blocks 2001-3000 spanning 11:46-12:30, we expand to include ALL blocks from 11:00-12:59
-- so that hour 11:00 (which was partial in the previous run) gets re-aggregated with
-- complete data. The ReplacingMergeTree will merge duplicates keeping the latest row.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    -- Find the hour boundaries for the current block range
    hour_bounds AS (
        SELECT
            toStartOfHour(min(block_date_time)) AS min_hour,
            toStartOfHour(max(block_date_time)) AS max_hour
        FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
    ),
    -- Find ALL blocks that fall within those hour boundaries
    blocks_in_hours AS (
        SELECT
            block_number,
            block_date_time,
            toUnixTimestamp(block_date_time) AS block_timestamp
        FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
        WHERE block_date_time >= (SELECT min_hour FROM hour_bounds) - INTERVAL 6 HOUR
          AND block_date_time < (SELECT max_hour FROM hour_bounds) + INTERVAL 1 HOUR
    ),
    -- Calculate time since previous block for each block
    -- Note: lagInFrame with self-reference default makes first row return 0 (filtered out later)
    blocks_with_time AS (
        SELECT
            block_number,
            block_date_time,
            block_timestamp,
            dateDiff('second',
                lagInFrame(block_date_time, 1, block_date_time) OVER (ORDER BY block_number),
                block_date_time
            ) AS block_time_seconds
        FROM blocks_in_hours
    ),
    -- Get opcode counts per block from int_block_opcode_gas
    opcode_per_block AS (
        SELECT
            block_number,
            sum(count) AS opcode_count,
            sum(gas) AS total_gas
        FROM {{ index .dep "{{transformation}}" "int_block_opcode_gas" "helpers" "from" }} FINAL
        WHERE block_number GLOBAL IN (SELECT block_number FROM blocks_in_hours)
        GROUP BY block_number
    ),
    -- First and last block with opcode data in each hour
    hour_coverage AS (
        SELECT
            toStartOfHour(b.block_date_time) AS hour,
            min(b.block_number) AS first_block,
            max(b.block_number) AS last_block
        FROM blocks_in_hours b
        GLOBAL INNER JOIN opcode_per_block o ON b.block_number = o.block_number
        GROUP BY hour
    ),
    -- Empty blocks (gas_used = 0 means no transactions, so zero opcodes) between the
    -- first and last block with opcode data in their hour
    empty_blocks AS (
        SELECT b.block_number
        FROM blocks_in_hours b
        GLOBAL INNER JOIN hour_coverage c ON toStartOfHour(b.block_date_time) = c.hour
        WHERE b.block_number BETWEEN c.first_block AND c.last_block
          AND b.block_number GLOBAL IN (
                SELECT block_number
                FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
                WHERE block_number GLOBAL IN (SELECT block_number FROM blocks_in_hours)
                  AND meta_network_name = '{{ .env.NETWORK }}'
                  AND gas_used = 0
          )
    ),
    -- Blocks that used gas but have no rows in int_block_opcode_gas, in an hour that has opcode data
    blocks_without_opcodes AS (
        SELECT b.block_number
        FROM blocks_in_hours b
        GLOBAL INNER JOIN hour_coverage c ON toStartOfHour(b.block_date_time) = c.hour
        WHERE b.block_number <= {{ .bounds.end }}
          AND b.block_number GLOBAL NOT IN (SELECT block_number FROM opcode_per_block)
          AND b.block_number GLOBAL IN (
                SELECT block_number
                FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
                WHERE block_number GLOBAL IN (SELECT block_number FROM blocks_in_hours)
                  AND meta_network_name = '{{ .env.NETWORK }}'
                  AND gas_used > 0
          )
    ),
    -- Of those, the blocks known to have run no opcodes, such as a block of plain transfers. The tracer writes a
    -- summary row for every transaction it traced, so each transaction needs one and none may count an opcode.
    traced_zero_opcode_blocks AS (
        SELECT traced.block_number AS block_number
        FROM (
            SELECT
                block_number,
                uniqExact(transaction_hash) AS transaction_count,
                sum(opcode_count) AS opcode_count
            FROM {{ index .dep "{{external}}" "canonical_execution_transaction_structlog_agg" "helpers" "from" }}
            WHERE block_number GLOBAL IN (SELECT block_number FROM blocks_without_opcodes)
              AND meta_network_name = '{{ .env.NETWORK }}'
            GROUP BY block_number
        ) AS traced
        GLOBAL INNER JOIN (
            SELECT
                block_number,
                uniqExact(transaction_hash) AS transaction_count
            FROM {{ index .dep "{{external}}" "canonical_execution_transaction" "helpers" "from" }}
            WHERE block_number GLOBAL IN (SELECT block_number FROM blocks_without_opcodes)
              AND meta_network_name = '{{ .env.NETWORK }}'
            GROUP BY block_number
        ) AS included ON traced.block_number = included.block_number
        WHERE traced.opcode_count = 0
          AND traced.transaction_count = included.transaction_count
    ),
    -- Join blocks with opcode counts and calculate per-block ops/sec. A block missing
    -- from int_block_opcode_gas is a source gap (e.g. before opcode indexing started),
    -- not a zero, so it is skipped along with its time unless it is an empty block within
    -- its hour's opcode data or its trace shows that it ran no opcodes. Hours without opcode data produce no row.
    blocks_with_ops AS (
        SELECT
            b.block_number,
            b.block_date_time,
            b.block_timestamp,
            b.block_time_seconds,
            COALESCE(o.opcode_count, 0) AS opcode_count,
            COALESCE(o.total_gas, 0) AS total_gas,
            -- ops/sec = opcode_count / actual_time_seconds (avoid div by zero)
            if(b.block_time_seconds > 0,
               toFloat32(COALESCE(o.opcode_count, 0)) / toFloat32(b.block_time_seconds),
               0) AS ops
        FROM blocks_with_time b
        GLOBAL LEFT JOIN opcode_per_block o ON b.block_number = o.block_number
        WHERE b.block_time_seconds IS NOT NULL  -- Skip first block (no previous to calculate gap)
          AND b.block_time_seconds > 0          -- Skip zero-time blocks
          AND (o.opcode_count > 0
               OR b.block_number GLOBAL IN (SELECT block_number FROM empty_blocks)
               OR b.block_number GLOBAL IN (SELECT block_number FROM traced_zero_opcode_blocks))
    ),
    -- Calculate 6-hour moving average for each block
    blocks_with_ma AS (
        SELECT
            block_number,
            block_date_time,
            block_time_seconds,
            opcode_count,
            total_gas,
            ops,
            -- 6-hour (21600 seconds) moving average of ops/sec
            -- Opcodes over seconds in the window, so short block gaps don't inflate it
            sum(opcode_count) OVER w / sum(block_time_seconds) OVER w AS ma_ops
        FROM blocks_with_ops
        WINDOW w AS (ORDER BY block_timestamp RANGE BETWEEN 21600 PRECEDING AND CURRENT ROW)
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toStartOfHour(block_date_time) AS hour_start_date_time,
    count() AS block_count,
    sum(opcode_count) AS total_opcode_count,
    sum(total_gas) AS total_gas,
    sum(block_time_seconds) AS total_seconds,
    -- Ops/sec stats using actual block time gaps
    round(avg(ops), 4) AS avg_ops,
    round(min(ops), 4) AS min_ops,
    round(max(ops), 4) AS max_ops,
    round(quantile(0.05)(ops), 4) AS p05_ops,
    round(quantile(0.50)(ops), 4) AS p50_ops,
    round(quantile(0.95)(ops), 4) AS p95_ops,
    round(stddevPop(ops), 4) AS stddev_ops,
    -- Bollinger bands (avg +/- 2 standard deviations)
    round(avg(ops) + 2 * stddevPop(ops), 4) AS upper_band_ops,
    round(avg(ops) - 2 * stddevPop(ops), 4) AS lower_band_ops,
    -- 6-hour moving average
    round(avg(ma_ops), 4) AS moving_avg_ops
FROM blocks_with_ma
WHERE block_date_time >= (SELECT min_hour FROM hour_bounds)
GROUP BY toStartOfHour(block_date_time)
