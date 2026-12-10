---
table: fct_transaction_failure_daily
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
  - transaction
  - glamsterdam
dependencies:
  - "{{external}}.canonical_execution_transaction"
  - "{{transformation}}.int_execution_block_by_date"
---
-- Daily failed and out-of-gas transactions across the whole network, one row a day. The counts follow
-- fct_transaction_out_of_gas_by_address_daily, so each day's failed_count and out_of_gas_count equal the sums of
-- that model's rows for the day. Its rows keep only recipients with a failure, so the transaction totals and the
-- 21,000-gas counts here can't be rebuilt from it.
--
-- A transaction counts as out of gas when it failed and used at least 98% of the gas it could spend, which from
-- AMSTERDAM_BLOCK_NUMBER is the lower of its limit and 2^24. EIP-7825 caps a transaction's gas at 2^24 from Osaka,
-- and EIP-8037 keeps that cap on execution gas while letting the limit rise above it, so the cap is a no-op
-- between the two forks and a network can set AMSTERDAM_BLOCK_NUMBER to either fork block. The rates are per day:
-- for several days add up the counts and divide.
--
-- The block range is widened to the whole days it touches, so the day at the head is rewritten with its later
-- blocks and the ReplacingMergeTree keeps the latest row.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    day_bounds AS (
        SELECT
            toDate(min(block_date_time)) AS min_day,
            toDate(max(block_date_time)) AS max_day
        FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND block_number > 0
    ),
    days AS (
        SELECT
            block_number,
            toDate(block_date_time) AS day_start_date
        FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
        WHERE block_date_time >= (SELECT min_day FROM day_bounds)
            AND block_date_time < (SELECT max_day FROM day_bounds) + INTERVAL 1 DAY
    ),
    transactions AS (
        SELECT
            block_number,
            success,
            gas_limit,
            gas_used,
            if(block_number >= {{ default "0" .env.AMSTERDAM_BLOCK_NUMBER }}, least(gas_limit, 16777216), gas_limit) AS spendable_gas
        FROM {{ index .dep "{{external}}" "canonical_execution_transaction" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN (SELECT min(block_number) FROM days) AND (SELECT max(block_number) FROM days)
            AND meta_network_name = '{{ .env.NETWORK }}'
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    d.day_start_date AS day_start_date,
    toUInt64(count()) AS transaction_count,
    toUInt64(countIf(NOT t.success)) AS failed_count,
    toUInt64(countIf(NOT t.success AND t.gas_used * 100 >= t.spendable_gas * 98)) AS out_of_gas_count,
    toUInt64(countIf(t.gas_limit = 21000)) AS gas_limit_21000_count,
    toUInt64(countIf(t.gas_limit = 21000 AND NOT t.success)) AS gas_limit_21000_failed_count,
    round(failed_count / greatest(transaction_count, 1), 6) AS failed_rate,
    round(out_of_gas_count / greatest(transaction_count, 1), 6) AS out_of_gas_rate,
    round(gas_limit_21000_failed_count / greatest(gas_limit_21000_count, 1), 6) AS gas_limit_21000_failed_rate
FROM transactions AS t
GLOBAL INNER JOIN days AS d ON d.block_number = t.block_number
GROUP BY day_start_date
SETTINGS parallel_distributed_insert_select = 0
