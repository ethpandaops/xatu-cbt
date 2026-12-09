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
---
-- The ETH balance of every address after the last transaction that changed it.
--
-- Balance diffs hold absolute before and after values, so the last diff in a range
-- is the address's balance at that point, with no running sum to carry forward.
-- Each run writes the last diff per address in its bounds, and the table keeps the
-- row with the highest block_number per address, so forward fill and backfill
-- converge in any order without reading the table back.
--
-- Diffs only cover transactions. Beacon withdrawals credit balances after a
-- block's transactions without a diff, so int_address_eth_withdrawal_by_block holds
-- them and fct_address_eth_balance adds those since each address's last diff.
INSERT INTO
  `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    address,
    last.1 AS block_number,
    last.2 AS transaction_index,
    last.3 AS balance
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
)
