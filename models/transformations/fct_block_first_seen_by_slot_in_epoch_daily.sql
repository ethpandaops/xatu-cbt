---
table: fct_block_first_seen_by_slot_in_epoch_daily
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
dependencies:
  - "{{transformation}}.fct_block_first_seen_by_node"
  - "{{transformation}}.fct_block_proposer"
---
-- Rewrites every day the bounds touch so partial days are recounted in full. Keys stored for those days that
-- the recount no longer produces are rewritten with zero counts and NULL times.
-- A block's time is the median across beacon nodes whose first event for it was block_gossip, which fires
-- after gossip validation. Other sources fire after import (block, head) or before validation (libp2p), and
-- the libp2p fleet changes size over time, which would move the medians.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    day_bounds AS (
        SELECT
            toDate(fromUnixTimestamp({{ .bounds.start }})) AS min_day,
            toDate(fromUnixTimestamp({{ .bounds.end }})) AS max_day
    ),
    block_first_seen AS (
        SELECT
            block_root,
            quantile(0.5)(seen_slot_start_diff) AS seen_ms
        FROM {{ index .dep "{{transformation}}" "fct_block_first_seen_by_node" "helpers" "from" }} FINAL
        WHERE slot_start_date_time >= (SELECT min_day FROM day_bounds)
          AND slot_start_date_time < (SELECT max_day FROM day_bounds) + INTERVAL 1 DAY
          AND source = 'beacon_api_eth_v1_events_block_gossip'
        GROUP BY block_root
    ),
    proposals AS (
        SELECT slot, slot_start_date_time, block_root, `status`
        FROM {{ index .dep "{{transformation}}" "fct_block_proposer" "helpers" "from" }} FINAL
        WHERE slot_start_date_time >= (SELECT min_day FROM day_bounds)
          AND slot_start_date_time < (SELECT max_day FROM day_bounds) + INTERVAL 1 DAY
          AND `status` IN ('canonical', 'orphaned')
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    day_start_date,
    slot_in_epoch_group,
    proposal_status,
    toUInt32(sum(block_count)) AS block_count,
    max(first_seen_p50_ms) AS first_seen_p50_ms,
    max(first_seen_p90_ms) AS first_seen_p90_ms,
    toUInt32(sum(after_3s_block_count)) AS after_3s_block_count,
    toUInt32(sum(after_4s_block_count)) AS after_4s_block_count
FROM (
    SELECT
        toDate(p.slot_start_date_time) AS day_start_date,
        multiIf(p.slot % 32 = 0, '0', p.slot % 32 = 1, '1', '2-31') AS slot_in_epoch_group,
        p.`status` AS proposal_status,
        count() AS block_count,
        toUInt32(round(quantile(0.5)(f.seen_ms))) AS first_seen_p50_ms,
        toUInt32(round(quantile(0.9)(f.seen_ms))) AS first_seen_p90_ms,
        countIf(f.seen_ms > 3000) AS after_3s_block_count,
        countIf(f.seen_ms > 4000) AS after_4s_block_count
    FROM proposals AS p
    GLOBAL INNER JOIN block_first_seen AS f ON p.block_root = f.block_root
    GROUP BY day_start_date, slot_in_epoch_group, proposal_status

    UNION ALL

    SELECT
        day_start_date,
        slot_in_epoch_group,
        proposal_status,
        0 AS block_count,
        NULL AS first_seen_p50_ms,
        NULL AS first_seen_p90_ms,
        0 AS after_3s_block_count,
        0 AS after_4s_block_count
    FROM `{{ .self.database }}`.`{{ .self.table }}` FINAL
    WHERE day_start_date >= (SELECT min_day FROM day_bounds)
      AND day_start_date <= (SELECT max_day FROM day_bounds)
)
GROUP BY day_start_date, slot_in_epoch_group, proposal_status
-- Merge counts across shards before inserting instead of each shard inserting its partial counts.
SETTINGS parallel_distributed_insert_select = 0, join_use_nulls = 1
