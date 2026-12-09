---
table: int_execution_block_slot
type: incremental
interval:
  type: block
  max: 100000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 10s"
  backfill: "@every 1m"
tags:
  - execution
  - block
  - slot
  - glamsterdam
  - eip7843
dependencies:
  - "{{external}}.canonical_execution_block"
---
-- Execution block to beacon slot, read from the block header's slot_number (EIP-7843, Glamsterdam), so execution
-- data joins consensus data on slot without going through the beacon block. Under ePBS a slot can have a beacon
-- block and no payload, which this mapping shows as a slot with no execution block.
--
-- Only blocks with a slot number have a row: blocks before the fork, and blocks collected before xatu v2.2.0
-- added the header fields, have none.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    block_number,
    block_hash,
    block_date_time,
    assumeNotNull(slot_number) AS slot,
    size,
    gas_used,
    gas_limit
FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
    AND meta_network_name = '{{ .env.NETWORK }}'
    AND slot_number IS NOT NULL
SETTINGS parallel_distributed_insert_select = 0
