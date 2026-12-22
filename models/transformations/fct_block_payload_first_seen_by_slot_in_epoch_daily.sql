---
table: fct_block_payload_first_seen_by_slot_in_epoch_daily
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
  - epbs
dependencies:
  - "{{transformation}}.fct_slot_payload_outcome"
  - "{{transformation}}.fct_block_payload_first_seen_by_node"
---
-- Gloas (ePBS) only: no payload envelopes exist before the fork, so this stays empty on networks without it.
-- Rewrites every day the bounds touch so partial days are recounted in full. Keys stored for those days that
-- the recount no longer produces are rewritten with zero counts and NULL times.
-- A payload's time is the median across beacon nodes of their execution_payload_gossip event, which fires after
-- gossip validation. Times cover canonical blocks whose external builder's payload was delivered (full). A
-- self-build's payload comes from the proposer, and an empty one was never delivered, so empties are counted
-- apart, with how many were still seen.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    day_bounds AS (
        SELECT
            toDate(fromUnixTimestamp({{ .bounds.start }})) AS min_day,
            toDate(fromUnixTimestamp({{ .bounds.end }})) AS max_day
    ),
    outcomes AS (
        SELECT slot_start_date_time, slot_in_epoch, block_root, payload_outcome
        FROM {{ index .dep "{{transformation}}" "fct_slot_payload_outcome" "helpers" "from" }} FINAL
        WHERE slot_start_date_time >= (SELECT min_day FROM day_bounds)
          AND slot_start_date_time < (SELECT max_day FROM day_bounds) + INTERVAL 1 DAY
          AND proposal_status = 'canonical'
          AND payload_outcome IN ('full', 'empty')
          AND is_self_build = false
    ),
    envelopes AS (
        SELECT block_root, quantile(0.5)(seen_slot_start_diff) AS seen_ms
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
    toUInt32(sum(payload_count)) AS payload_count,
    max(first_seen_p50_ms) AS first_seen_p50_ms,
    max(first_seen_p90_ms) AS first_seen_p90_ms,
    toUInt32(sum(empty_payload_count)) AS empty_payload_count,
    toUInt32(sum(empty_seen_count)) AS empty_seen_count
FROM (
    SELECT
        toDate(o.slot_start_date_time) AS day_start_date,
        multiIf(o.slot_in_epoch = 0, '0', o.slot_in_epoch = 1, '1', '2-31') AS slot_in_epoch_group,
        countIf(o.payload_outcome = 'full' AND e.seen_ms IS NOT NULL) AS payload_count,
        if(payload_count = 0, NULL,
           toUInt32(round(quantileIf(0.5)(e.seen_ms, o.payload_outcome = 'full' AND e.seen_ms IS NOT NULL)))) AS first_seen_p50_ms,
        if(payload_count = 0, NULL,
           toUInt32(round(quantileIf(0.9)(e.seen_ms, o.payload_outcome = 'full' AND e.seen_ms IS NOT NULL)))) AS first_seen_p90_ms,
        countIf(o.payload_outcome = 'empty') AS empty_payload_count,
        countIf(o.payload_outcome = 'empty' AND e.seen_ms IS NOT NULL) AS empty_seen_count
    FROM outcomes AS o
    GLOBAL LEFT JOIN envelopes AS e ON o.block_root = e.block_root
    GROUP BY day_start_date, slot_in_epoch_group

    UNION ALL

    SELECT
        day_start_date,
        slot_in_epoch_group,
        0 AS payload_count,
        NULL AS first_seen_p50_ms,
        NULL AS first_seen_p90_ms,
        0 AS empty_payload_count,
        0 AS empty_seen_count
    FROM `{{ .self.database }}`.`{{ .self.table }}` FINAL
    WHERE day_start_date >= (SELECT min_day FROM day_bounds)
      AND day_start_date <= (SELECT max_day FROM day_bounds)
)
GROUP BY day_start_date, slot_in_epoch_group
-- Merge counts across shards before inserting instead of each shard inserting its partial counts.
SETTINGS parallel_distributed_insert_select = 0, join_use_nulls = 1
