---
table: fct_bridge_withdrawal_daily
type: scheduled
schedule: "@every 1h"
tags:
  - execution
  - bridge
dependencies:
  - "{{transformation}}.fct_op_withdrawal"
  - "{{transformation}}.int_op_withdrawal_proof"
  - "{{transformation}}.int_op_withdrawal_finalization"
  - "{{transformation}}.fct_op_dispute_game"
  - "{{transformation}}.fct_arbitrum_withdrawal"
  - "{{transformation}}.int_lighter_withdrawal"
  - "{{transformation}}.dim_bridge_contract"
  - "{{transformation}}.int_bridge_contract_change"
  - "{{external}}.canonical_execution_block"
---
-- Withdrawals per day and chain. OP Stack chains prove withdrawals on L1 before
-- finalizing them, so they fill every column. Arbitrum chains and Lighter only
-- show the payout on L1, so their proof and open columns are null.
--
-- An open OP Stack withdrawal's state at the end of a day comes from its latest
-- proof by then. Each proof holds from its block until the next proof or the
-- finalization. It needs a new proof once the chain stops using its factory or
-- L2OutputOracle, at the block after that contract's last block in
-- dim_bridge_contract, or at once when dim_bridge_contract never listed it, and
-- once its game is retired or blacklisted, or at once when the game was not of
-- the respected type when created. Otherwise it could have been finalized once
-- the proof is more than the proof maturity delay old and its game resolved for
-- the defender more than the finality delay before, with the delays in force at
-- the end of the day, as in fct_op_withdrawal. Proofs made against an
-- L2OutputOracle used its 7 days. Time to finalize runs from the proof the finalization used:
-- the finalizer's latest proof before it, or the latest proof of any submitter
-- on portals that kept one. An event belongs to the UTC day it happened on, so
-- the end of a day counts the events before the next midnight, and today ends
-- at the time of the run. finalized_value counts withdrawals whose call
-- succeeded: a failed call leaves the ETH in the portal.
SELECT throwIf(
    (
        SELECT count()
        FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
        WHERE role = 'portal' AND protocol = 'op_stack'
    ) = 0 AND '{{ .env.NETWORK }}' = 'mainnet',
    'dim_bridge_contract has no OP Stack contracts yet'
);

INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
toDate(fromUnixTimestamp({{ .task.start }})) AS today,
portals AS (
    SELECT DISTINCT address, chain
    FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
    WHERE role = 'portal' AND protocol = 'op_stack'
),
sources AS (
    SELECT served_chain, address, if(countIf(end_block IS NULL) > 0, NULL, max(end_block) + 1) AS retire_block
    FROM (
        SELECT arrayJoin(arrayConcat([chain], shared_with)) AS served_chain, address, end_block
        FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
        WHERE role IN ('dispute_game_factory', 'l2_output_oracle') AND protocol = 'op_stack'
    )
    GROUP BY served_chain, address
),
retirements AS (
    SELECT s.served_chain AS served_chain, s.address AS address, b.block_date_time AS retired_date_time
    FROM sources AS s
    GLOBAL LEFT JOIN (
        SELECT block_number, toDateTime(block_date_time) AS block_date_time
        FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
        WHERE meta_network_name = '{{ .env.NETWORK }}'
            AND block_number GLOBAL IN (SELECT assumeNotNull(retire_block) FROM sources WHERE retire_block IS NOT NULL)
    ) AS b ON b.block_number = s.retire_block
),
proofs AS (
    SELECT
        pt.chain AS chain,
        w.withdrawal_hash AS withdrawal_hash,
        w.block_number AS block_number,
        w.log_index AS log_index,
        w.block_date_time AS proven_date_time,
        coalesce(w.proof_submitter, w.caller) AS submitter,
        coalesce(w.dispute_game_factory, w.l2_output_oracle) AS source,
        w.dispute_game_address AS game_address
    FROM {{ index .dep "{{transformation}}" "int_op_withdrawal_proof" "helpers" "from" }} AS w FINAL
    GLOBAL INNER JOIN portals AS pt ON pt.address = w.portal
),
finalizations AS (
    SELECT
        pt.chain AS chain,
        f.withdrawal_hash AS withdrawal_hash,
        min(f.block_number) AS block_number,
        min(f.block_date_time) AS finalized_date_time,
        argMin(tuple(f.proof_submitter), (f.block_number, f.log_index)).1 AS submitter
    FROM {{ index .dep "{{transformation}}" "int_op_withdrawal_finalization" "helpers" "from" }} AS f FINAL
    GLOBAL INNER JOIN portals AS pt ON pt.address = f.portal
    GROUP BY chain, withdrawal_hash
),
games AS (
    SELECT game_address, status, resolved_date_time, created_date_time
    FROM {{ index .dep "{{transformation}}" "fct_op_dispute_game" "helpers" "from" }} FINAL
),
game_rule_events AS (
    -- Retirements, respected game types and blacklisted games, for every chain
    -- the emitting portal or AnchorStateRegistry serves.
    SELECT
        r.served_chain AS served_chain,
        c.block_date_time AS event_date_time,
        c.event_name AS event_name,
        c.topic0 AS topic0,
        multiIf(
            c.event_name = 'retirement_timestamp_set', toDateTime(reinterpretAsUInt64(reverse(unhex(substring(c.data, 51, 16))))),
            c.event_name = 'respected_game_type_set' AND c.topic2 != '', toDateTime(reinterpretAsUInt64(reverse(unhex(substring(c.topic2, 51, 16))))),
            NULL
        ) AS retire_created_until,
        multiIf(
            c.event_name = 'respected_game_type_set' AND c.topic1 != '', reinterpretAsUInt32(reverse(unhex(substring(c.topic1, 59, 8)))),
            c.event_name = 'respected_game_type_set', reinterpretAsUInt32(reverse(unhex(substring(c.data, 59, 8)))),
            NULL
        ) AS respected_game_type,
        if(c.event_name = 'dispute_game_blacklisted', lower(concat('0x', substring(c.topic1, 27, 40))), '') AS blacklisted_game
    FROM {{ index .dep "{{transformation}}" "int_bridge_contract_change" "helpers" "from" }} AS c FINAL
    GLOBAL INNER JOIN (
        SELECT DISTINCT address, arrayJoin(arrayConcat([chain], shared_with)) AS served_chain
        FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
        WHERE role IN ('portal', 'anchor_state_registry') AND protocol = 'op_stack'
    ) AS r ON r.address = c.address
    WHERE c.event_name IN ('retirement_timestamp_set', 'respected_game_type_set', 'dispute_game_blacklisted')
),
chain_retirements AS (
    -- A retirement makes unusable every game created at or before its timestamp,
    -- so every proof made by then, whether or not the game itself is known here.
    -- An AnchorStateRegistry's first initialization sets its retirement timestamp
    -- to that block's time without emitting RetirementTimestampSet.
    SELECT served_chain, groupArray(retired_at) AS retired_times, groupArray(retired_until) AS retired_untils
    FROM (
        SELECT served_chain, event_date_time AS retired_at, assumeNotNull(retire_created_until) AS retired_until
        FROM game_rule_events
        WHERE retire_created_until IS NOT NULL
        UNION ALL
        SELECT r.served_chain AS served_chain, min(c.block_date_time) AS retired_at, min(c.block_date_time) AS retired_until
        FROM {{ index .dep "{{transformation}}" "int_bridge_contract_change" "helpers" "from" }} AS c FINAL
        GLOBAL INNER JOIN (
            SELECT DISTINCT address, arrayJoin(arrayConcat([chain], shared_with)) AS served_chain
            FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
            WHERE role = 'anchor_state_registry' AND protocol = 'op_stack'
        ) AS r ON r.address = c.address
        WHERE c.event_name = 'initialized'
        GROUP BY r.served_chain, c.address
    )
    GROUP BY served_chain
),
game_validity AS (
    -- When each game was blacklisted for each chain it secures, and whether its
    -- type was the respected one when it was created.
    SELECT
        g.served_chain AS served_chain,
        g.game_address AS game_address,
        minIf(toNullable(e.event_date_time), e.blacklisted_game = g.game_address) AS blacklisted_date_time,
        argMaxIf(e.respected_game_type, e.event_date_time,
            e.respected_game_type IS NOT NULL AND e.respected_game_type != 4294967295 AND e.event_date_time <= g.created_date_time) AS respected_at_creation,
        countIf(e.respected_game_type IS NOT NULL AND e.respected_game_type != 4294967295 AND e.event_date_time <= g.created_date_time) > 0
            AND respected_at_creation != any(g.game_type) AS not_respected
    FROM (
        SELECT game_address, game_type, created_date_time, arrayJoin(arrayConcat([chain], shared_with)) AS served_chain
        FROM {{ index .dep "{{transformation}}" "fct_op_dispute_game" "helpers" "from" }} FINAL
    ) AS g
    GLOBAL INNER JOIN game_rule_events AS e ON e.served_chain = g.served_chain
    GROUP BY served_chain, game_address
),

proof_spans AS (
    -- Each proof is the latest from its block until the next proof or the finalization.
    SELECT
        p.chain AS chain,
        p.withdrawal_hash AS withdrawal_hash,
        p.proven_date_time AS proven_date_time,
        p.source AS source,
        p.game_address AS game_address,
        least(
            ifNull(p.next_proven_date_time, toDateTime('2106-01-01 00:00:00')),
            ifNull(f.finalized_date_time, toDateTime('2106-01-01 00:00:00')),
            toDateTime(today + 2)
        ) AS span_end
    FROM (
        SELECT *,
            leadInFrame(toNullable(proven_date_time)) OVER (
                PARTITION BY chain, withdrawal_hash ORDER BY block_number, log_index
                ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING
            ) AS next_proven_date_time
        FROM proofs
    ) AS p
    GLOBAL LEFT JOIN finalizations AS f ON f.chain = p.chain AND f.withdrawal_hash = p.withdrawal_hash
    WHERE f.finalized_date_time IS NULL OR p.proven_date_time < f.finalized_date_time
),
open_days AS (
    -- Every day whose end falls inside a proof's span, with the withdrawal's state then.
    SELECT
        s.chain AS chain,
        day,
        least(toDateTime(day + 1), fromUnixTimestamp({{ .task.start }})) AS day_end,
        s.source IS NOT NULL AND ifNull(
            r.served_chain IS NULL
            OR r.retired_date_time < day_end
            OR arrayExists((t, u) -> t < day_end AND (s.proven_date_time <= u OR ifNull(g.created_date_time <= u, false)), cr.retired_times, cr.retired_untils)
            OR gv.blacklisted_date_time < day_end
            OR gv.not_respected,
            false) AS reproving,
        NOT reproving AND s.source IS NOT NULL AND ifNull(
            s.proven_date_time + toIntervalSecond(
                if(s.game_address IS NULL OR s.chain != 'base' OR day_end <= toDateTime('2026-05-26 19:59:59', 'UTC'), 604800, 86400)
            ) < day_end
            AND (
                s.game_address IS NULL
                OR (g.status = 'defender_wins'
                    AND g.resolved_date_time + toIntervalSecond(if(s.chain = 'base' AND day_end > toDateTime('2026-05-26 19:59:59', 'UTC'), 0, 302400)) < day_end)
            ),
            false) AS past_window
    FROM proof_spans AS s
    ARRAY JOIN arrayMap(
        i -> toDate(s.proven_date_time) + i,
        range(toUInt32(greatest(0, dateDiff('day', toDate(s.proven_date_time), toDate(s.span_end - 86400)) + 1)))
    ) AS day
    GLOBAL LEFT JOIN retirements AS r ON r.served_chain = s.chain AND r.address = s.source
    GLOBAL LEFT JOIN games AS g ON g.game_address = s.game_address
    GLOBAL LEFT JOIN game_validity AS gv ON gv.served_chain = s.chain AND gv.game_address = s.game_address
    GLOBAL LEFT JOIN chain_retirements AS cr ON cr.served_chain = s.chain
    WHERE day <= today
),
finalizing_proofs AS (
    -- The proof each finalization used.
    SELECT
        f.chain AS chain,
        f.withdrawal_hash AS withdrawal_hash,
        toDate(f.finalized_date_time) AS finalized_day,
        toUInt32(dateDiff('second',
            if(countIf(p.submitter = f.submitter) > 0,
               argMaxIf(p.proven_date_time, (p.block_number, p.log_index), p.submitter = f.submitter),
               argMax(p.proven_date_time, (p.block_number, p.log_index))),
            any(f.finalized_date_time))) AS seconds
    FROM finalizations AS f
    GLOBAL INNER JOIN proofs AS p ON p.chain = f.chain AND p.withdrawal_hash = f.withdrawal_hash
    WHERE p.block_number <= f.block_number
    GROUP BY f.chain, f.withdrawal_hash, f.finalized_date_time, f.submitter, finalized_day
),
daily_quantiles AS (
    SELECT chain, finalized_day AS day,
        toUInt32(quantileExact(0.5)(seconds)) AS p50,
        toUInt32(quantileExact(0.9)(seconds)) AS p90
    FROM finalizing_proofs
    GROUP BY chain, day
),
rolling_quantiles AS (
    SELECT chain, finalized_day + offset AS day,
        toUInt32(quantileExact(0.5)(seconds)) AS p50,
        toUInt32(quantileExact(0.9)(seconds)) AS p90
    FROM finalizing_proofs
    ARRAY JOIN range(30) AS offset
    WHERE finalized_day + offset <= today
    GROUP BY chain, day
),
op_rows AS (
    SELECT chain, toDate(first_proven_date_time) AS day,
        toUInt32(1) AS proven, toUInt32(0) AS finalized, toUInt256(0) AS value,
        toUInt32(0) AS open, toUInt32(0) AS past_window, toUInt32(0) AS reproving,
        if(chain = 'op_mainnet', toNullable(toUInt32(l2_sent_confirmed_false)), NULL) AS not_sent,
        toUInt32(ifNull(hash_matches, true) = false) AS hash_mismatch
    FROM {{ index .dep "{{transformation}}" "fct_op_withdrawal" "helpers" "from" }} FINAL
    WHERE first_proven_date_time IS NOT NULL
    UNION ALL
    SELECT chain, toDate(assumeNotNull(finalized_date_time)) AS day,
        0, 1, if(ifNull(finalized_success, false), ifNull(withdrawal_value, toUInt256(0)), toUInt256(0)),
        0, 0, 0,
        if(chain = 'op_mainnet', toNullable(toUInt32(0)), NULL),
        0
    FROM {{ index .dep "{{transformation}}" "fct_op_withdrawal" "helpers" "from" }} FINAL
    WHERE finalized
    UNION ALL
    SELECT chain, day,
        0, 0, toUInt256(0),
        1, toUInt32(past_window), toUInt32(reproving),
        if(chain = 'op_mainnet', toNullable(toUInt32(0)), NULL),
        0
    FROM open_days
),
op_daily AS (
    SELECT chain, day,
        sum(proven) AS proven_count,
        sum(finalized) AS finalized_count,
        sum(value) AS finalized_value,
        sum(open) AS open_count,
        sum(past_window) AS open_past_window_count,
        sum(reproving) AS reproving_count,
        sum(not_sent) AS not_sent_count,
        sum(hash_mismatch) AS hash_mismatch_count
    FROM op_rows
    GROUP BY chain, day
),
payout_daily AS (
    SELECT chain, toDate(block_date_time) AS day, toUInt32(count()) AS finalized_count, sum(eth_value) AS finalized_value
    FROM {{ index .dep "{{transformation}}" "fct_arbitrum_withdrawal" "helpers" "from" }} FINAL
    GROUP BY chain, day
    UNION ALL
    SELECT chain, toDate(block_date_time) AS day, toUInt32(count()) AS finalized_count,
        sumIf(ifNull(amount, toUInt256(0)), token_address IS NULL) AS finalized_value
    FROM {{ index .dep "{{transformation}}" "int_lighter_withdrawal" "helpers" "from" }} FINAL
    GROUP BY chain, day
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    o.day AS day_start_date,
    o.chain AS chain,
    toNullable(toUInt32(o.proven_count)) AS proven_count,
    toUInt32(o.finalized_count) AS finalized_count,
    o.finalized_value AS finalized_value,
    toNullable(toUInt32(o.open_count)) AS open_count,
    toNullable(toUInt32(o.open_past_window_count)) AS open_past_window_count,
    toNullable(toUInt32(o.reproving_count)) AS reproving_count,
    o.not_sent_count AS not_sent_count,
    toNullable(toUInt32(o.hash_mismatch_count)) AS hash_mismatch_count,
    dq.p50 AS p50_proof_to_finalization_seconds,
    dq.p90 AS p90_proof_to_finalization_seconds,
    rq.p50 AS p50_proof_to_finalization_seconds_30d,
    rq.p90 AS p90_proof_to_finalization_seconds_30d
FROM op_daily AS o
GLOBAL LEFT JOIN daily_quantiles AS dq ON dq.chain = o.chain AND dq.day = o.day
GLOBAL LEFT JOIN rolling_quantiles AS rq ON rq.chain = o.chain AND rq.day = o.day
UNION ALL
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    day AS day_start_date,
    chain,
    NULL, finalized_count, finalized_value, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
FROM payout_daily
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
