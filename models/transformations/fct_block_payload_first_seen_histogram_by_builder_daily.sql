---
table: fct_block_payload_first_seen_histogram_by_builder_daily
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
  - payload
  - builder
  - epbs
  - histogram
dependencies:
  - "{{transformation}}.fct_slot_payload_outcome"
  - "{{transformation}}.fct_block_payload_first_seen_by_node"
---
-- Gloas (ePBS) only: blocks before the fork have no bid, so this stays empty on networks without it.
-- Rewrites every day the bounds touch so partial days are recounted in full. Keys stored for those days that
-- the recount no longer produces are rewritten with zero counts.
-- A payload's time is the median across beacon nodes of their execution_payload_gossip event, which fires after
-- gossip validation. Blocks whose payload no node reported stay in the counts, so a builder's share of payloads
-- seen by a given time is a share of all its canonical blocks.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    day_bounds AS (
        SELECT
            toDate(fromUnixTimestamp({{ .bounds.start }})) AS min_day,
            toDate(fromUnixTimestamp({{ .bounds.end }})) AS max_day
    ),
    outcomes AS (
        SELECT slot_start_date_time, slot_in_epoch, block_root, payload_outcome, builder_index, is_self_build
        FROM {{ index .dep "{{transformation}}" "fct_slot_payload_outcome" "helpers" "from" }} FINAL
        WHERE slot_start_date_time >= (SELECT min_day FROM day_bounds)
          AND slot_start_date_time < (SELECT max_day FROM day_bounds) + INTERVAL 1 DAY
          AND proposal_status = 'canonical'
          AND is_self_build IS NOT NULL
    ),
    envelopes AS (
        SELECT block_root, toUInt32(round(quantile(0.5)(seen_slot_start_diff))) AS seen_ms
        FROM {{ index .dep "{{transformation}}" "fct_block_payload_first_seen_by_node" "helpers" "from" }} FINAL
        WHERE slot_start_date_time >= (SELECT min_day FROM day_bounds)
          AND slot_start_date_time < (SELECT max_day FROM day_bounds) + INTERVAL 1 DAY
          AND source = 'beacon_api_eth_v1_events_execution_payload_gossip'
        GROUP BY block_root
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    day_start_date,
    slot_in_epoch_group,
    is_self_build,
    builder_index,
    payload_outcome,
    is_seen,
    bucket_lower_ms,
    toUInt32(sum(n)) AS block_count
FROM (
    SELECT
        toDate(o.slot_start_date_time) AS day_start_date,
        multiIf(o.slot_in_epoch = 0, '0', o.slot_in_epoch = 1, '1', '2-31') AS slot_in_epoch_group,
        assumeNotNull(o.is_self_build) AS is_self_build,
        if(is_self_build, 0, ifNull(o.builder_index, 0)) AS builder_index,
        o.payload_outcome AS payload_outcome,
        e.seen_ms IS NOT NULL AS is_seen,
        toUInt16(least(intDiv(ifNull(e.seen_ms, 0), 100) * 100, 12000)) AS bucket_lower_ms,
        count() AS n
    FROM outcomes AS o
    GLOBAL LEFT JOIN envelopes AS e ON o.block_root = e.block_root
    GROUP BY day_start_date, slot_in_epoch_group, is_self_build, builder_index, payload_outcome, is_seen, bucket_lower_ms

    UNION ALL

    SELECT
        day_start_date,
        slot_in_epoch_group,
        is_self_build,
        builder_index,
        payload_outcome,
        is_seen,
        bucket_lower_ms,
        toUInt64(0) AS n
    FROM `{{ .self.database }}`.`{{ .self.table }}` FINAL
    WHERE day_start_date >= (SELECT min_day FROM day_bounds)
      AND day_start_date <= (SELECT max_day FROM day_bounds)
)
GROUP BY day_start_date, slot_in_epoch_group, is_self_build, builder_index, payload_outcome, is_seen, bucket_lower_ms
-- Merge counts across shards before inserting instead of each shard inserting its partial counts.
SETTINGS parallel_distributed_insert_select = 0, join_use_nulls = 1
