---
table: fct_bridge_proof_daily
type: scheduled
schedule: "@every 1h"
tags:
  - execution
  - bridge
dependencies:
  - "{{transformation}}.fct_op_dispute_game"
  - "{{transformation}}.fct_arbitrum_assertion"
  - "{{transformation}}.int_lighter_batch"
---
-- State claims per day, chain and kind: OP Stack dispute games, Arbitrum
-- assertions and Lighter batch commits. A claim is open from its creation until
-- it resolves: a game when it resolves, an assertion when it is confirmed or
-- rejected, and a batch when it is verified or reverted. A Lighter revert takes
-- back every committed batch above the number it leaves, so a batch resolves
-- against its proposer when a revert to a lower number comes before its
-- verification. Games with an unknown status count as neither. An event
-- belongs to the UTC day it happened on. A kind's days end at the last day its
-- source has reached, so open claims never carry past the data.
-- Assertions whose rollup was replaced (status superseded) carry no resolution
-- time and are left out of open_count.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
(SELECT toDate(max(created_date_time)) FROM {{ index .dep "{{transformation}}" "fct_op_dispute_game" "helpers" "from" }}) AS last_game_day,
(SELECT toDate(max(block_date_time)) FROM {{ index .dep "{{transformation}}" "fct_arbitrum_assertion" "helpers" "from" }}) AS last_assertion_day,
(SELECT toDate(max(block_date_time)) FROM {{ index .dep "{{transformation}}" "int_lighter_batch" "helpers" "from" }}) AS last_batch_day,
commits AS (
    SELECT chain, `rollup`, block_number, log_index, block_date_time, batch_number
    FROM {{ index .dep "{{transformation}}" "int_lighter_batch" "helpers" "from" }} FINAL
    WHERE event_name = 'commit'
),
verifications AS (
    SELECT `rollup`, block_number, block_date_time, batch_number
    FROM {{ index .dep "{{transformation}}" "int_lighter_batch" "helpers" "from" }} FINAL
    WHERE event_name = 'verification'
),
reverts AS (
    SELECT `rollup`, block_number, log_index, block_date_time, batch_number
    FROM {{ index .dep "{{transformation}}" "int_lighter_batch" "helpers" "from" }} FINAL
    WHERE event_name = 'revert'
),
reverted AS (
    SELECT c.rollup AS commit_rollup, c.block_number AS commit_block_number, c.log_index AS commit_log_index, c.batch_number AS commit_batch_number,
        min(r.block_date_time) AS reverted_date_time
    FROM commits AS c
    GLOBAL INNER JOIN reverts AS r ON r.rollup = c.rollup
    WHERE (r.block_number, r.log_index) > (c.block_number, c.log_index) AND r.batch_number < c.batch_number
    GROUP BY commit_rollup, commit_block_number, commit_log_index, commit_batch_number
),
batches AS (
    SELECT
        c.chain AS chain,
        c.block_date_time AS created_date_time,
        multiIf(
            v.block_date_time IS NOT NULL AND (rv.reverted_date_time IS NULL OR v.block_date_time <= rv.reverted_date_time), v.block_date_time,
            rv.reverted_date_time
        ) AS resolved_date_time,
        if(resolved_date_time IS NULL, NULL, v.block_date_time IS NOT NULL AND resolved_date_time = v.block_date_time) AS resolved_for
    FROM commits AS c
    GLOBAL ASOF LEFT JOIN verifications AS v
        ON v.rollup = c.rollup AND v.batch_number = c.batch_number AND v.block_number >= c.block_number
    GLOBAL LEFT JOIN reverted AS rv
        ON rv.commit_rollup = c.rollup AND rv.commit_block_number = c.block_number
        AND rv.commit_log_index = c.log_index AND rv.commit_batch_number = c.batch_number
),
claims AS (
    SELECT
        chain,
        'dispute_game' AS kind,
        shared_with,
        created_date_time,
        move_count > 0 AS contested,
        resolved_date_time,
        if(status IN ('defender_wins', 'challenger_wins'), status = 'defender_wins', NULL) AS resolved_for,
        true AS tracked,
        last_game_day AS last_day
    FROM {{ index .dep "{{transformation}}" "fct_op_dispute_game" "helpers" "from" }} FINAL
    UNION ALL
    SELECT
        chain,
        'assertion',
        CAST([] AS Array(LowCardinality(String))),
        block_date_time,
        sibling_count > 0,
        coalesce(confirmed_date_time, rejected_date_time),
        multiIf(confirmed_date_time IS NOT NULL, true, rejected_date_time IS NOT NULL, false, NULL),
        status != 'superseded',
        last_assertion_day
    FROM {{ index .dep "{{transformation}}" "fct_arbitrum_assertion" "helpers" "from" }} FINAL
    UNION ALL
    SELECT chain, 'lighter_batch', CAST([] AS Array(LowCardinality(String))), created_date_time, false, resolved_date_time, resolved_for, true, last_batch_day
    FROM batches
),
gaps AS (
    SELECT chain, kind, created_date_time,
        if(previous = toDateTime(0), NULL, toUInt32(dateDiff('second', previous, created_date_time))) AS gap
    FROM (
        SELECT chain, kind, created_date_time,
            lagInFrame(created_date_time) OVER (
                PARTITION BY chain, kind ORDER BY created_date_time
                ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
            ) AS previous
        FROM claims
    )
),
rows AS (
    SELECT chain, kind, shared_with, toDate(created_date_time) AS day,
        toUInt32(1) AS created, toUInt32(contested) AS contested, toUInt32(0) AS open,
        toUInt32(0) AS resolved_for, toUInt32(0) AS resolved_against
    FROM claims
    UNION ALL
    SELECT chain, kind, shared_with, toDate(assumeNotNull(resolved_date_time)),
        0, 0, 0, toUInt32(assumeNotNull(resolved_for)), toUInt32(NOT assumeNotNull(resolved_for))
    FROM claims
    WHERE resolved_date_time IS NOT NULL AND resolved_for IS NOT NULL AND toDate(assumeNotNull(resolved_date_time)) <= last_day
    UNION ALL
    SELECT chain, kind, shared_with, day, 0, 0, 1, 0, 0
    FROM claims
    ARRAY JOIN arrayMap(
        i -> toDate(created_date_time) + i,
        range(toUInt32(greatest(0, dateDiff(
            'day',
            toDate(created_date_time),
            toDate(ifNull(resolved_date_time, toDateTime(last_day + 2)) - 86400)
        ) + 1)))
    ) AS day
    WHERE tracked AND day <= last_day
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    r.day AS day_start_date,
    r.chain AS chain,
    r.kind AS kind,
    r.shared_with AS shared_with,
    r.created_count AS created_count,
    r.contested_count AS contested_count,
    r.open_count AS open_count,
    r.resolved_for_count AS resolved_for_count,
    r.resolved_against_count AS resolved_against_count,
    g.p50_gap_seconds AS p50_gap_seconds,
    g.max_gap_seconds AS max_gap_seconds,
    g.latest_created_date_time AS latest_created_date_time
FROM (
    SELECT chain, kind, day,
        arraySort(groupUniqArrayArray(shared_with)) AS shared_with,
        sum(created) AS created_count,
        sum(contested) AS contested_count,
        sum(open) AS open_count,
        sum(resolved_for) AS resolved_for_count,
        sum(resolved_against) AS resolved_against_count
    FROM rows
    GROUP BY chain, kind, day
) AS r
GLOBAL LEFT JOIN (
    SELECT chain, kind, toDate(created_date_time) AS day,
        if(countIf(gap IS NOT NULL) = 0, NULL, toUInt32(quantileExactIf(0.5)(assumeNotNull(gap), gap IS NOT NULL))) AS p50_gap_seconds,
        maxIf(gap, gap IS NOT NULL) AS max_gap_seconds,
        max(created_date_time) AS latest_created_date_time
    FROM gaps
    GROUP BY chain, kind, day
) AS g ON g.chain = r.chain AND g.kind = r.kind AND g.day = r.day
SETTINGS join_use_nulls = 1;

DELETE FROM
  `{{ .self.database }}`.`{{ .self.table }}{{ if .clickhouse.cluster }}{{ .clickhouse.local_suffix }}{{ end }}`
{{ if .clickhouse.cluster }}
  ON CLUSTER '{{ .clickhouse.cluster }}'
{{ end }}
WHERE updated_date_time < fromUnixTimestamp({{ .task.start }})
{{ if .clickhouse.cluster }}
SETTINGS lightweight_deletes_sync = 0
{{ end }};
