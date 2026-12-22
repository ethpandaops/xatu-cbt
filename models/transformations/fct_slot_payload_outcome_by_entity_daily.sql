---
table: fct_slot_payload_outcome_by_entity_daily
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
  - entity
dependencies:
  - "{{transformation}}.fct_slot_payload_outcome"
  - "{{transformation}}.fct_block_proposer_by_entity"
---
-- Rewrites every day the bounds touch so partial days are recounted in full. Keys stored for those days that
-- the recount no longer produces are rewritten with zero counts. Slot 0 and slot 1 are kept apart from slots
-- 2 to 31: the proposer at slot 1 decides whether a late slot-0 block is orphaned, so slot 1 belongs to the
-- epoch boundary as well.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    day_bounds AS (
        SELECT
            toDate(fromUnixTimestamp({{ .bounds.start }})) AS min_day,
            toDate(fromUnixTimestamp({{ .bounds.end }})) AS max_day
    ),
    outcomes AS (
        SELECT slot, slot_start_date_time, slot_in_epoch, proposal_status, payload_outcome
        FROM {{ index .dep "{{transformation}}" "fct_slot_payload_outcome" "helpers" "from" }} FINAL
        WHERE slot_start_date_time >= (SELECT min_day FROM day_bounds)
          AND slot_start_date_time < (SELECT max_day FROM day_bounds) + INTERVAL 1 DAY
    ),
    attribution AS (
        SELECT slot, organisation, operator_organisation
        FROM {{ index .dep "{{transformation}}" "fct_block_proposer_by_entity" "helpers" "from" }} FINAL
        WHERE slot_start_date_time >= (SELECT min_day FROM day_bounds)
          AND slot_start_date_time < (SELECT max_day FROM day_bounds) + INTERVAL 1 DAY
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    day_start_date,
    slot_in_epoch_group,
    organisation,
    operator_organisation,
    toUInt32(sum(slot_count)) AS slot_count,
    toUInt32(sum(block_count)) AS block_count,
    toUInt32(sum(orphaned_block_count)) AS orphaned_block_count,
    toUInt32(sum(missed_slot_count)) AS missed_slot_count,
    toUInt32(sum(full_payload_count)) AS full_payload_count,
    toUInt32(sum(empty_payload_count)) AS empty_payload_count,
    toUInt32(sum(unknown_payload_count)) AS unknown_payload_count
FROM (
    SELECT
        toDate(o.slot_start_date_time) AS day_start_date,
        multiIf(o.slot_in_epoch = 0, '0', o.slot_in_epoch = 1, '1', '2-31') AS slot_in_epoch_group,
        ifNull(a.organisation, 'unknown') AS organisation,
        ifNull(a.operator_organisation, 'unknown') AS operator_organisation,
        count() AS slot_count,
        countIf(o.proposal_status = 'canonical') AS block_count,
        countIf(o.proposal_status = 'orphaned') AS orphaned_block_count,
        countIf(o.proposal_status = 'missed') AS missed_slot_count,
        countIf(o.proposal_status = 'canonical' AND o.payload_outcome = 'full') AS full_payload_count,
        countIf(o.proposal_status = 'canonical' AND o.payload_outcome = 'empty') AS empty_payload_count,
        countIf(o.proposal_status = 'canonical' AND o.payload_outcome = 'unknown') AS unknown_payload_count
    FROM outcomes AS o
    GLOBAL LEFT JOIN attribution AS a ON o.slot = a.slot
    GROUP BY day_start_date, slot_in_epoch_group, organisation, operator_organisation

    UNION ALL

    SELECT
        day_start_date,
        slot_in_epoch_group,
        organisation,
        operator_organisation,
        0 AS slot_count,
        0 AS block_count,
        0 AS orphaned_block_count,
        0 AS missed_slot_count,
        0 AS full_payload_count,
        0 AS empty_payload_count,
        0 AS unknown_payload_count
    FROM `{{ .self.database }}`.`{{ .self.table }}` FINAL
    WHERE day_start_date >= (SELECT min_day FROM day_bounds)
      AND day_start_date <= (SELECT max_day FROM day_bounds)
)
GROUP BY day_start_date, slot_in_epoch_group, organisation, operator_organisation
-- Merge counts across shards before inserting instead of each shard inserting its partial counts.
SETTINGS parallel_distributed_insert_select = 0, join_use_nulls = 1
