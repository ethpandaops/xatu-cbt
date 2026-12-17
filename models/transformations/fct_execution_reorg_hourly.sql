---
table: fct_execution_reorg_hourly
type: incremental
interval:
  type: block
  max: 7200
schedules:
  forwardfill: "@every 5m"
  backfill: "@every 30s"
tags:
  - hourly
  - execution
  - reorg
dependencies:
  - "{{transformation}}.fct_execution_block"
---
-- Hourly counts of execution reorgs by depth. A reorg is an orphaned block built on a canonical one, with the
-- orphaned blocks built on it. Its depth is how many heights that branch spans, and it counts in the hour of its
-- first block. Branches follow parent hashes rather than adjacent heights, so two one-block reorgs at neighbouring
-- heights stay two reorgs. Each run rewrites every hour its range touches.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH RECURSIVE
    hour_bounds AS (
        SELECT
            toStartOfHour(min(block_date_time)) AS min_hour,
            toStartOfHour(max(block_date_time)) AS max_hour
        FROM {{ index .dep "{{transformation}}" "fct_execution_block" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND status = 'canonical'
    ),
    hour_blocks AS (
        SELECT
            min(block_number) AS min_block,
            max(block_number) AS max_block
        FROM {{ index .dep "{{transformation}}" "fct_execution_block" "helpers" "from" }} FINAL
        WHERE status = 'canonical'
            AND block_date_time >= (SELECT min_hour FROM hour_bounds)
            AND block_date_time < (SELECT max_hour FROM hour_bounds) + INTERVAL 1 HOUR
    ),
    target_hours AS (
        SELECT DISTINCT toStartOfHour(block_date_time) AS hour_start_date_time
        FROM {{ index .dep "{{transformation}}" "fct_execution_block" "helpers" "from" }} FINAL
        WHERE status = 'canonical'
            AND block_date_time >= (SELECT min_hour FROM hour_bounds)
            AND block_date_time < (SELECT max_hour FROM hour_bounds) + INTERVAL 1 HOUR
    ),
    -- 64 blocks either side, so a reorg on the edge of the hours keeps its whole branch.
    orphaned AS (
        SELECT
            block_number,
            block_hash,
            any(parent_hash) AS parent_hash,
            any(block_date_time) AS block_date_time
        FROM {{ index .dep "{{transformation}}" "fct_execution_block" "helpers" "from" }} FINAL
        WHERE status = 'orphaned'
            AND block_number >= (SELECT min_block FROM hour_blocks) - 64
            AND block_number <= (SELECT max_block FROM hour_blocks) + 64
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
            toStartOfHour(reorg_start_date_time) AS hour_start_date_time,
            toUInt16(depth) AS depth,
            toUInt32(count()) AS reorg_count
        FROM (
            SELECT
                any(root_date_time) AS reorg_start_date_time,
                max(block_number) - min(block_number) + 1 AS depth
            FROM branches
            GROUP BY root_hash
        )
        WHERE reorg_start_date_time >= (SELECT min_hour FROM hour_bounds)
            AND reorg_start_date_time < (SELECT max_hour FROM hour_bounds) + INTERVAL 1 HOUR
        GROUP BY hour_start_date_time, depth
    ),
    -- Depths already written for these hours, so a count that no longer holds is rewritten as zero.
    existing_depths AS (
        SELECT DISTINCT e.depth AS depth
        FROM `{{ .self.database }}`.`{{ .self.table }}` AS e FINAL
        GLOBAL INNER JOIN target_hours h ON e.hour_start_date_time = h.hour_start_date_time
    ),
    depth_dim AS (
        SELECT depth FROM existing_depths
        UNION DISTINCT
        SELECT depth FROM reorg_counts
    ),
    candidate_rows AS (
        SELECT
            h.hour_start_date_time,
            d.depth
        FROM target_hours h
        GLOBAL CROSS JOIN depth_dim d
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    c.hour_start_date_time,
    c.depth,
    toUInt32(coalesce(r.reorg_count, toUInt32(0))) AS reorg_count
FROM candidate_rows c
GLOBAL LEFT JOIN reorg_counts r
    ON c.hour_start_date_time = r.hour_start_date_time
    AND c.depth = r.depth
