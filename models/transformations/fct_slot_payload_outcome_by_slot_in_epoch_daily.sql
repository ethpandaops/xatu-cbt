---
table: fct_slot_payload_outcome_by_slot_in_epoch_daily
type: incremental
interval:
  type: slot
  max: 604800
schedules:
  forwardfill: "@every 1h"
  backfill: "@every 30s"
tags:
  - daily
  - slot
  - block
  - payload
dependencies:
  - "{{transformation}}.fct_slot_payload_outcome"
---
-- Rewrites every day the bounds touch so partial days are recounted in full. Every day has a row for each of
-- the 32 slot positions, so no key can vanish on a recount.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    day_bounds AS (
        SELECT
            toDate(fromUnixTimestamp({{ .bounds.start }})) AS min_day,
            toDate(fromUnixTimestamp({{ .bounds.end }})) AS max_day
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toDate(slot_start_date_time) AS day_start_date,
    slot_in_epoch,
    toUInt32(count()) AS slot_count,
    toUInt32(countIf(proposal_status = 'canonical')) AS block_count,
    toUInt32(countIf(proposal_status = 'orphaned')) AS orphaned_block_count,
    toUInt32(countIf(proposal_status = 'missed')) AS missed_slot_count,
    toUInt32(countIf(proposal_status = 'canonical' AND payload_outcome = 'full')) AS full_payload_count,
    toUInt32(countIf(proposal_status = 'canonical' AND payload_outcome = 'empty')) AS empty_payload_count,
    toUInt32(countIf(proposal_status = 'canonical' AND payload_outcome = 'unknown')) AS unknown_payload_count
FROM {{ index .dep "{{transformation}}" "fct_slot_payload_outcome" "helpers" "from" }} FINAL
WHERE slot_start_date_time >= (SELECT min_day FROM day_bounds)
  AND slot_start_date_time < (SELECT max_day FROM day_bounds) + INTERVAL 1 DAY
GROUP BY day_start_date, slot_in_epoch
-- Merge counts across shards before inserting instead of each shard inserting its partial counts.
SETTINGS parallel_distributed_insert_select = 0
