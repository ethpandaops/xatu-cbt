---
table: int_address_eth_withdrawal_by_block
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
  - "{{external}}.canonical_beacon_block"
---
-- ETH credited to each address by beacon withdrawals, per execution block.
--
-- Withdrawals are applied after a block's transactions and leave no balance diff,
-- so fct_address_eth_balance adds these to the last diffed balance. Amounts are
-- converted from Gwei to wei to match the diffs.
INSERT INTO
  `{{ .self.database }}`.`{{ .self.table }}`
WITH
blocks AS (
    SELECT slot, block_root, execution_payload_block_number AS block_number
    FROM {{ index .dep "{{external}}" "canonical_beacon_block" "helpers" "from" }} FINAL
    WHERE slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND execution_payload_block_number IS NOT NULL
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    b.block_number AS block_number,
    lower(toString(w.withdrawal_address)) AS address,
    count() AS withdrawal_count,
    sum(toUInt256(w.withdrawal_amount)) * 1000000000 AS amount
FROM {{ index .dep "{{external}}" "canonical_beacon_block_withdrawal" "helpers" "from" }} AS w FINAL
GLOBAL INNER JOIN blocks AS b ON w.slot = b.slot AND w.block_root = b.block_root
WHERE w.slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
    AND w.meta_network_name = '{{ .env.NETWORK }}'
GROUP BY block_number, address
