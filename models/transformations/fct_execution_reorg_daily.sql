---
table: fct_execution_reorg_daily
type: incremental
interval:
  type: block
  max: 50400
schedules:
  forwardfill: "@every 1h"
  backfill: "@every 30s"
tags:
  - daily
  - execution
  - reorg
dependencies:
  - "{{transformation}}.fct_execution_block"
---
-- Daily counts of execution reorgs by depth. A reorg is an orphaned block built on a canonical one, with the
-- orphaned blocks built on it. Its depth is how many heights that branch spans, and it counts in the day of its
-- first block. Branches follow parent hashes rather than adjacent heights, so two one-block reorgs at neighbouring
-- heights stay two reorgs. Each run rewrites every day its range touches.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH RECURSIVE
    day_bounds AS (
        SELECT
            toStartOfDay(min(block_date_time)) AS min_day,
            toStartOfDay(max(block_date_time)) AS max_day
        FROM {{ index .dep "{{transformation}}" "fct_execution_block" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND status = 'canonical'
    ),
    day_blocks AS (
        SELECT
            min(block_number) AS min_block,
            max(block_number) AS max_block
        FROM {{ index .dep "{{transformation}}" "fct_execution_block" "helpers" "from" }} FINAL
        WHERE status = 'canonical'
            AND block_date_time >= (SELECT min_day FROM day_bounds)
            AND block_date_time < (SELECT max_day FROM day_bounds) + INTERVAL 1 DAY
    ),
    target_days AS (
        SELECT DISTINCT toDate(block_date_time) AS day_start_date
        FROM {{ index .dep "{{transformation}}" "fct_execution_block" "helpers" "from" }} FINAL
        WHERE status = 'canonical'
            AND block_date_time >= (SELECT min_day FROM day_bounds)
            AND block_date_time < (SELECT max_day FROM day_bounds) + INTERVAL 1 DAY
    ),
    -- 64 blocks either side, so a reorg on the edge of the days keeps its whole branch.
    orphaned AS (
        SELECT
            block_number,
            block_hash,
            any(parent_hash) AS parent_hash,
            any(block_date_time) AS block_date_time
        FROM {{ index .dep "{{transformation}}" "fct_execution_block" "helpers" "from" }} FINAL
        WHERE status = 'orphaned'
            AND block_number >= (SELECT min_block FROM day_blocks) - 64
            AND block_number <= (SELECT max_block FROM day_blocks) + 64
        GROUP BY block_number, block_hash
    ),
    branches AS (
        SELECT
            block_number,
            block_hash,
            block_hash AS root_hash,
            block_date_time AS root_date_time
        FROM orphaned
        WHERE parent_hash GLOBAL NOT IN (SELECT block_hash FROM orphaned)
        UNION ALL
        SELECT
            o.block_number,
            o.block_hash,
            b.root_hash,
            b.root_date_time
        FROM orphaned o
        INNER JOIN branches b ON o.parent_hash = b.block_hash
    ),
    reorg_counts AS (
        SELECT
            toDate(reorg_start_date_time) AS day_start_date,
            toUInt16(depth) AS depth,
            toUInt32(count()) AS reorg_count
        FROM (
            SELECT
                any(root_date_time) AS reorg_start_date_time,
                max(block_number) - min(block_number) + 1 AS depth
            FROM branches
            GROUP BY root_hash
        )
        WHERE reorg_start_date_time >= (SELECT min_day FROM day_bounds)
            AND reorg_start_date_time < (SELECT max_day FROM day_bounds) + INTERVAL 1 DAY
        GROUP BY day_start_date, depth
    ),
    -- Depths already written for these days, so a count that no longer holds is rewritten as zero.
    existing_depths AS (
        SELECT DISTINCT e.depth AS depth
        FROM `{{ .self.database }}`.`{{ .self.table }}` AS e FINAL
        GLOBAL INNER JOIN target_days h ON e.day_start_date = h.day_start_date
    ),
    depth_dim AS (
        SELECT depth FROM existing_depths
        UNION DISTINCT
        SELECT depth FROM reorg_counts
    ),
    candidate_rows AS (
        SELECT
            h.day_start_date,
            d.depth
        FROM target_days h
        GLOBAL CROSS JOIN depth_dim d
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    c.day_start_date,
    c.depth,
    toUInt32(coalesce(r.reorg_count, toUInt32(0))) AS reorg_count
FROM candidate_rows c
GLOBAL LEFT JOIN reorg_counts r
    ON c.day_start_date = r.day_start_date
    AND c.depth = r.depth
