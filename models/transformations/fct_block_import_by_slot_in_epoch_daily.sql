---
table: fct_block_import_by_slot_in_epoch_daily
type: incremental
interval:
  type: slot
  max: 86400
schedules:
  forwardfill: "@every 1h"
  backfill: "@every 30s"
tags:
  - daily
  - slot
  - block
  - engine
dependencies:
  - "{{transformation}}.int_block_canonical"
  - "{{transformation}}.fct_block_first_seen_by_node"
  - "{{transformation}}.fct_head_first_seen_by_node"
  - - "{{transformation}}.int_block_canonical"
    - "{{transformation}}.int_engine_new_payload"
---
-- The canonical block in the OR group keeps engine coverage from bounding the range: engine data starts later than
-- block data on every network and has gaps, and only the newPayload columns read it.
-- Rewrites every day the bounds touch so partial days are recounted in full. Keys stored for those days that
-- the recount no longer produces are rewritten with zero counts and NULL times.
-- Each observation is one Xatu node's view of one canonical block, matched across tables on the node
-- (meta_client_name) and the block root. A node's arrival is its block_gossip event, which fires after gossip
-- validation, and its import ends at its head event.
-- Left out, because their events would misstate the time:
--   grandine and silver emit block_gossip at or after import, so block to head reads about 0 ms.
--   For Gloas and later blocks, teku's head event waits for the payload envelope, so it measures the builder, and
--   lighthouse's head event for a slot-0 block comes about 9 s after the block on most nodes, so neither
--   marks import.
-- tysm is a Prysm build and counts as prysm. From Gloas on, newPayload runs on the payload envelope after the
-- head event, so the arrival, newPayload and head split covers pre-Gloas blocks only. newPayload's own
-- duration covers every block.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    day_bounds AS (
        SELECT
            toDate(fromUnixTimestamp({{ .bounds.start }})) AS min_day,
            toDate(fromUnixTimestamp({{ .bounds.end }})) AS max_day
    ),
    blocks AS (
        SELECT block_root, slot, slot_start_date_time, block_version NOT IN ('phase0', 'altair', 'bellatrix', 'capella', 'deneb', 'electra', 'fulu') AS is_gloas
        FROM {{ index .dep "{{transformation}}" "int_block_canonical" "helpers" "from" }} FINAL
        WHERE slot_start_date_time >= (SELECT min_day FROM day_bounds)
          AND slot_start_date_time < (SELECT max_day FROM day_bounds) + INTERVAL 1 DAY
    ),
    arrivals AS (
        SELECT
            block_root,
            meta_client_name,
            min(seen_slot_start_diff) AS seen_ms,
            if(any(meta_consensus_implementation) = 'tysm', 'prysm', any(meta_consensus_implementation)) AS consensus_client
        FROM {{ index .dep "{{transformation}}" "fct_block_first_seen_by_node" "helpers" "from" }} FINAL
        WHERE slot_start_date_time >= (SELECT min_day FROM day_bounds)
          AND slot_start_date_time < (SELECT max_day FROM day_bounds) + INTERVAL 1 DAY
          AND source = 'beacon_api_eth_v1_events_block_gossip'
          AND meta_consensus_implementation NOT IN ('grandine', 'silver')
        GROUP BY block_root, meta_client_name
    ),
    heads AS (
        SELECT block_root, meta_client_name, min(seen_slot_start_diff) AS head_ms
        FROM {{ index .dep "{{transformation}}" "fct_head_first_seen_by_node" "helpers" "from" }} FINAL
        WHERE slot_start_date_time >= (SELECT min_day FROM day_bounds)
          AND slot_start_date_time < (SELECT max_day FROM day_bounds) + INTERVAL 1 DAY
        GROUP BY block_root, meta_client_name
    ),
    engine AS (
        SELECT
            block_root,
            meta_client_name,
            min(toUnixTimestamp64Milli(requested_date_time) - toInt64(toUnixTimestamp(slot_start_date_time)) * 1000) AS requested_ms,
            argMin(duration_ms, requested_date_time) AS duration_ms
        FROM {{ index .dep "{{transformation}}" "int_engine_new_payload" "helpers" "from" }} FINAL
        WHERE slot_start_date_time >= (SELECT min_day FROM day_bounds)
          AND slot_start_date_time < (SELECT max_day FROM day_bounds) + INTERVAL 1 DAY
          AND status = 'VALID'
        GROUP BY block_root, meta_client_name
    ),
    observations AS (
        SELECT
            toDate(b.slot_start_date_time) AS day_start_date,
            multiIf(b.slot % 32 = 0, '0', b.slot % 32 = 1, '1', '2-31') AS slot_in_epoch_group,
            a.consensus_client AS consensus_client,
            b.is_gloas AS is_gloas,
            h.head_ms - a.seen_ms AS block_to_head_ms,
            e.requested_ms - a.seen_ms AS arrival_to_new_payload_ms,
            e.duration_ms AS new_payload_ms,
            h.head_ms - (e.requested_ms + e.duration_ms) AS new_payload_to_head_ms,
            e.requested_ms IS NOT NULL AS has_engine
        FROM arrivals AS a
        GLOBAL INNER JOIN blocks AS b ON a.block_root = b.block_root
        GLOBAL INNER JOIN heads AS h ON a.block_root = h.block_root AND a.meta_client_name = h.meta_client_name
        GLOBAL LEFT JOIN engine AS e ON a.block_root = e.block_root AND a.meta_client_name = e.meta_client_name
        WHERE NOT (a.consensus_client IN ('teku', 'lighthouse') AND b.is_gloas)
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    day_start_date,
    slot_in_epoch_group,
    consensus_client,
    toUInt32(sum(observation_count)) AS observation_count,
    max(block_to_head_p50_ms) AS block_to_head_p50_ms,
    toUInt32(sum(new_payload_observation_count)) AS new_payload_observation_count,
    max(new_payload_p50_ms) AS new_payload_p50_ms,
    toUInt32(sum(split_observation_count)) AS split_observation_count,
    max(arrival_to_new_payload_p50_ms) AS arrival_to_new_payload_p50_ms,
    max(new_payload_to_head_p50_ms) AS new_payload_to_head_p50_ms
FROM (
    SELECT
        day_start_date,
        slot_in_epoch_group,
        consensus_client,
        count() AS observation_count,
        toInt32(round(quantile(0.5)(block_to_head_ms))) AS block_to_head_p50_ms,
        countIf(has_engine) AS new_payload_observation_count,
        if(countIf(has_engine) = 0, NULL, toUInt32(round(quantileIf(0.5)(new_payload_ms, has_engine)))) AS new_payload_p50_ms,
        countIf(has_engine AND NOT is_gloas) AS split_observation_count,
        if(countIf(has_engine AND NOT is_gloas) = 0, NULL,
           toInt32(round(quantileIf(0.5)(arrival_to_new_payload_ms, has_engine AND NOT is_gloas)))) AS arrival_to_new_payload_p50_ms,
        if(countIf(has_engine AND NOT is_gloas) = 0, NULL,
           toInt32(round(quantileIf(0.5)(new_payload_to_head_ms, has_engine AND NOT is_gloas)))) AS new_payload_to_head_p50_ms
    FROM observations
    GROUP BY day_start_date, slot_in_epoch_group, consensus_client

    UNION ALL

    SELECT
        day_start_date,
        slot_in_epoch_group,
        consensus_client,
        0 AS observation_count,
        NULL AS block_to_head_p50_ms,
        0 AS new_payload_observation_count,
        NULL AS new_payload_p50_ms,
        0 AS split_observation_count,
        NULL AS arrival_to_new_payload_p50_ms,
        NULL AS new_payload_to_head_p50_ms
    FROM `{{ .self.database }}`.`{{ .self.table }}` FINAL
    WHERE day_start_date >= (SELECT min_day FROM day_bounds)
      AND day_start_date <= (SELECT max_day FROM day_bounds)
)
GROUP BY day_start_date, slot_in_epoch_group, consensus_client
-- Merge counts across shards before inserting instead of each shard inserting its partial counts.
SETTINGS parallel_distributed_insert_select = 0, join_use_nulls = 1
