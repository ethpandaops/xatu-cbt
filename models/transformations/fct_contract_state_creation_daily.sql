---
table: fct_contract_state_creation_daily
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
  - state
  - glamsterdam
  - eip8037
dependencies:
  - "{{external}}.canonical_execution_transaction_gas"
  - "{{external}}.canonical_execution_transaction"
  - "{{transformation}}.int_execution_block_by_date"
---
-- Daily EIP-8037 state gas per recipient address: who buys new state, and how many bytes of it.
--
-- One row per day and to_address for every address whose transactions used state gas that day. to_address is
-- empty for a contract creation. state_bytes divides the state gas by the cost per state byte (1530).
-- plain_transfer_count counts transactions with no calldata that used state gas, which is a value transfer
-- that created its recipient's account (120 state bytes, 183,600 state gas).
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
        WHERE block_number BETWEEN {{ .bounds.start }} - 7200 AND {{ .bounds.end }} + 7200
            AND toDate(block_date_time) BETWEEN (SELECT min_day FROM day_bounds) AND (SELECT max_day FROM day_bounds)
    ),
    state_gas AS (
        SELECT
            block_number,
            transaction_hash,
            ifNull(state_gas_used, 0) AS state_gas_used,
            ifNull(execution_gas_used, 0) AS execution_gas_used
        FROM {{ index .dep "{{external}}" "canonical_execution_transaction_gas" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN (SELECT min(block_number) FROM days) AND (SELECT max(block_number) FROM days)
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND state_gas_used > 0
    ),
    transactions AS (
        SELECT
            block_number,
            transaction_hash,
            ifNull(to_address, '') AS to_address,
            from_address,
            n_input_bytes
        FROM {{ index .dep "{{external}}" "canonical_execution_transaction" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN (SELECT min(block_number) FROM days) AND (SELECT max(block_number) FROM days)
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND (block_number, transaction_hash) GLOBAL IN (SELECT block_number, transaction_hash FROM state_gas)
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    d.day_start_date AS day_start_date,
    t.to_address AS to_address,
    toUInt32(count()) AS transaction_count,
    toUInt32(uniqExact(t.from_address)) AS sender_count,
    sum(g.state_gas_used) AS state_gas_used,
    intDiv(sum(g.state_gas_used), 1530) AS state_bytes,
    sum(g.execution_gas_used) AS execution_gas_used,
    toUInt32(countIf(t.n_input_bytes = 0 AND t.to_address != '')) AS plain_transfer_count
FROM state_gas AS g
GLOBAL INNER JOIN transactions AS t ON t.block_number = g.block_number AND t.transaction_hash = g.transaction_hash
GLOBAL INNER JOIN days AS d ON d.block_number = g.block_number
GROUP BY day_start_date, to_address
SETTINGS parallel_distributed_insert_select = 0
