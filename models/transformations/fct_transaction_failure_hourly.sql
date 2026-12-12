---
table: fct_transaction_failure_hourly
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
  - transaction
  - glamsterdam
dependencies:
  - "{{external}}.canonical_execution_transaction"
  - "{{transformation}}.int_execution_block_by_date"
---
-- Hourly failed and out-of-gas transactions across the whole network, one row an hour, counted as in
-- fct_transaction_failure_daily, so each day's hours add up to its daily row. The rates are per hour: for several
-- hours add up the counts and divide. The fork's own hour mixes blocks from before and after the fork.
--
-- The block range is widened to the whole hours it touches, so the hour at the head is rewritten with its later
-- blocks and the ReplacingMergeTree keeps the latest row.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    hour_bounds AS (
        SELECT
            toStartOfHour(min(block_date_time)) AS min_hour,
            toStartOfHour(max(block_date_time)) AS max_hour
        FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND block_number > 0
    ),
    hours AS (
        SELECT
            block_number,
            toStartOfHour(block_date_time) AS hour_start_date_time
        FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
        WHERE block_date_time >= (SELECT min_hour FROM hour_bounds)
            AND block_date_time < (SELECT max_hour FROM hour_bounds) + INTERVAL 1 HOUR
    ),
    transactions AS (
        SELECT
            block_number,
            success,
            gas_limit,
            gas_used,
            if(block_number >= {{ default "0" .env.AMSTERDAM_BLOCK_NUMBER }}, least(gas_limit, 16777216), gas_limit) AS spendable_gas
        FROM {{ index .dep "{{external}}" "canonical_execution_transaction" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN (SELECT min(block_number) FROM hours) AND (SELECT max(block_number) FROM hours)
            AND meta_network_name = '{{ .env.NETWORK }}'
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    h.hour_start_date_time AS hour_start_date_time,
    toUInt64(count()) AS transaction_count,
    toUInt64(countIf(NOT t.success)) AS failed_count,
    toUInt64(countIf(NOT t.success AND t.gas_used * 100 >= t.spendable_gas * 98)) AS out_of_gas_count,
    toUInt64(countIf(t.gas_limit = 21000)) AS gas_limit_21000_count,
    toUInt64(countIf(t.gas_limit = 21000 AND NOT t.success)) AS gas_limit_21000_failed_count,
    round(failed_count / greatest(transaction_count, 1), 6) AS failed_rate,
    round(out_of_gas_count / greatest(transaction_count, 1), 6) AS out_of_gas_rate,
    round(gas_limit_21000_failed_count / greatest(gas_limit_21000_count, 1), 6) AS gas_limit_21000_failed_rate
FROM transactions AS t
GLOBAL INNER JOIN hours AS h ON h.block_number = t.block_number
GROUP BY hour_start_date_time
SETTINGS parallel_distributed_insert_select = 0
