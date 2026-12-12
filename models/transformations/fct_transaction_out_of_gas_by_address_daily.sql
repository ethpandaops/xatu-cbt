---
table: fct_transaction_out_of_gas_by_address_daily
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
-- Daily failures and out-of-gas failures per recipient address, kept for every address that had a failed
-- transaction that day. Days with no failure at an address have no row, so compare rates over days that have one.
--
-- Glamsterdam reprices state creation (EIP-8037), state access (EIP-8038) and intrinsic gas (EIP-2780), so a
-- contract or wallet that hard-codes a gas limit starts running out of gas at the fork. A transfer that creates
-- an account now costs 204,600 gas, so the gas_limit_21000 columns follow the transfers that still send the old
-- fixed limit. Comparing an address's out_of_gas_count / transaction_count before and after a fork lists what
-- the repricing broke.
--
-- A transaction counts as out of gas when it failed and used at least 98% of the gas it could spend: the
-- receipt carries no failure reason, and a revert returns the gas it did not use. Most are an out-of-gas in a
-- sub-call that the top level then reverted on. EIP-7825 caps a transaction's gas at 2^24 from Osaka, and from
-- Glamsterdam EIP-8037 keeps that cap on execution gas while letting the limit rise above it, so from
-- AMSTERDAM_BLOCK_NUMBER (0, the default, for chains that start past the fork) the gas it could spend is the
-- lower of its limit and 2^24. The cap is a no-op between the two forks, so either fork block works.
--
-- to_address is empty for a contract creation.
--
-- The block range is widened to the whole days it touches, so the day at the head is rewritten with its later
-- blocks and the ReplacingMergeTree keeps the latest row. Only recipients with a failure that day are
-- aggregated, which keeps the per-recipient state small.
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
            ifNull(to_address, '') AS to_address,
            from_address,
            success,
            gas_limit,
            gas_used,
            if(block_number >= {{ default "0" .env.AMSTERDAM_BLOCK_NUMBER }}, least(gas_limit, 16777216), gas_limit) AS spendable_gas
        FROM {{ index .dep "{{external}}" "canonical_execution_transaction" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN (SELECT min(block_number) FROM days) AND (SELECT max(block_number) FROM days)
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND ifNull(to_address, '') GLOBAL IN (
                SELECT ifNull(to_address, '')
                FROM {{ index .dep "{{external}}" "canonical_execution_transaction" "helpers" "from" }}
                WHERE block_number BETWEEN (SELECT min(block_number) FROM days) AND (SELECT max(block_number) FROM days)
                    AND meta_network_name = '{{ .env.NETWORK }}'
                    AND NOT success
            )
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    d.day_start_date AS day_start_date,
    t.to_address AS to_address,
    toUInt32(count()) AS transaction_count,
    toUInt32(countIf(NOT t.success)) AS failed_count,
    toUInt32(countIf(NOT t.success AND t.gas_used * 100 >= t.spendable_gas * 98)) AS out_of_gas_count,
    toUInt32(uniqExact(t.from_address)) AS sender_count,
    toUInt32(uniqExactIf(t.from_address, NOT t.success AND t.gas_used * 100 >= t.spendable_gas * 98)) AS out_of_gas_sender_count,
    toUInt32(countIf(t.gas_limit = 21000)) AS gas_limit_21000_count,
    toUInt32(countIf(t.gas_limit = 21000 AND NOT t.success)) AS gas_limit_21000_failed_count
FROM transactions AS t
GLOBAL INNER JOIN days AS d ON d.block_number = t.block_number
GROUP BY day_start_date, to_address
HAVING failed_count > 0
SETTINGS parallel_distributed_insert_select = 0
