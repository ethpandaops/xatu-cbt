---
table: int_address_eth_balance_last_diff
type: incremental
interval:
  type: block
  max: 10000
fill:
  direction: "head"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 30s"
tags:
  - execution
  - balance
dependencies:
  - "{{external}}.canonical_execution_balance_diffs"
  - "{{external}}.canonical_execution_block"
---
-- The ETH balance of every address after the last transaction that changed it,
-- with that block's timestamp.
--
-- Balance diffs hold absolute before and after values, so the last diff in a range
-- is the address's balance at that point, with no running sum to carry forward.
-- Each run writes the last diff per address in its bounds, and the table keeps the
-- row with the highest block_number per address, so forward fill and backfill
-- converge in any order without reading the table back.
--
-- Diffs only cover transactions. Beacon withdrawals credit balances after a
-- block's transactions without a diff, so int_address_eth_withdrawal_by_slot
-- holds them and fct_address_eth_balance adds those from block_date_time on.
-- Changes outside both are missed until the address next transacts: genesis
-- allocations, pre-merge block and uncle rewards, and the DAO fork's irregular
-- state change, which fct_address_eth_balance corrects on mainnet.
INSERT INTO
  `{{ .self.database }}`.`{{ .self.table }}`
WITH
blocks AS (
    SELECT block_number, toDateTime(block_date_time) AS block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    d.address AS address,
    b.block_number AS block_number,
    b.block_date_time AS block_date_time,
    d.last.2 AS transaction_index,
    d.last.3 AS balance
FROM (
    -- Aggregated under another name, since output aliases matching source columns
    -- would replace those columns in WHERE and inside the aggregates.
    SELECT
        address,
        argMax((block_number, transaction_index, to_value), (block_number, transaction_index, internal_index)) AS last
    FROM {{ index .dep "{{external}}" "canonical_execution_balance_diffs" "helpers" "from" }}
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
    GROUP BY address
) AS d
GLOBAL INNER JOIN blocks AS b ON b.block_number = d.last.1
