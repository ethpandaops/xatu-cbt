---
table: int_address_eth_withdrawal_by_slot
type: incremental
interval:
  type: slot
  max: 86400
fill:
  direction: "head"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 30s"
tags:
  - execution
  - balance
  - withdrawal
dependencies:
  - "{{external}}.canonical_beacon_block_withdrawal"
---
-- ETH credited to each address by beacon withdrawals, per slot.
--
-- Withdrawals are applied after a block's transactions and leave no balance diff,
-- so fct_address_eth_balance_daily adds these to the last diffed balance. The execution
-- block that applies a slot's withdrawals has the slot start as its timestamp,
-- before and after Gloas, so slot_start_date_time places them against diffs
-- without reading the beacon block, whose execution block number is empty from
-- Gloas on.
--
-- The withdrawal table records each withdrawal at the slot whose payload paid it,
-- so a withdrawal held back by a withheld payload lands at the next applied one.
-- Rows are deduplicated by withdrawal_index, which is unique on chain, keeping the
-- latest slot: a slot loaded under two block roots counts once, and so does a
-- withdrawal that Cannon also wrote for an orphaned Gloas payload before it was
-- paid (on Sepolia and devnets before December 2026, up to 11 slots apart). Each
-- run reads 768 s past its bounds and leaves out withdrawals paid after them, so
-- the run covering the paid slot counts them, whatever order runs happen in.
-- Amounts are converted from Gwei to wei to match the diffs.
INSERT INTO
  `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    paid.1 AS slot,
    paid.2 AS slot_start_date_time,
    paid.3 AS address,
    count() AS withdrawal_count,
    sum(paid.4) AS amount
FROM (
    -- Aggregated under another name, since output aliases matching source columns
    -- would replace those columns inside the aggregates.
    SELECT
        withdrawal_index,
        argMax(
            (slot, slot_start_date_time, lower(toString(withdrawal_address)), toUInt256(withdrawal_amount) * 1000000000),
            slot
        ) AS paid
    FROM {{ index .dep "{{external}}" "canonical_beacon_block_withdrawal" "helpers" "from" }} FINAL
    WHERE slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }}) + 768
        AND meta_network_name = '{{ .env.NETWORK }}'
    GROUP BY withdrawal_index
)
WHERE paid.2 <= fromUnixTimestamp({{ .bounds.end }})
GROUP BY paid.1, paid.2, paid.3
