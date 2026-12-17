---
table: fct_op_withdrawal
type: scheduled
schedule: "@every 1h"
tags:
  - execution
  - bridge
dependencies:
  - "{{transformation}}.int_op_withdrawal_proof"
  - "{{transformation}}.int_op_withdrawal_finalization"
  - "{{transformation}}.fct_op_dispute_game"
  - "{{transformation}}.dim_bridge_contract"
  - "{{transformation}}.int_op_withdrawal_check"
  - "{{transformation}}.int_bridge_contract_change"
---
-- The current state of every withdrawal of the OP Stack chains in
-- dim_bridge_contract seen on L1: one row per chain and withdrawal hash, from
-- every proof and the finalization, with the state of the dispute game behind
-- it: the game of the proof the finalization used once it is finalized, and the
-- latest proof's game before. A withdrawal finalized with no proof in the table, such as
-- one proven before the proofs were processed, still gets a row. Each run
-- rewrites every withdrawal and deletes the rows of earlier runs, so later
-- proofs, finalizations, game resolutions and registry changes are picked up.
--
-- needs_reproof and open_past_window describe open withdrawals by their latest
-- proof. A proof must be made again when the chain stopped using its factory or
-- L2OutputOracle, or never listed it, or when its game was retired, blacklisted
-- or not of the respected type when created, as the portal and its
-- AnchorStateRegistry check. Otherwise the withdrawal could have been finalized
-- once the proof is more than the proof maturity delay old and its game resolved
-- for the defender more than the finality delay ago. OP Mainnet and Unichain use
-- 7 days and 3.5 days. Base used the same until its upgrade at block 25,181,743
-- (2026-05-26 19:59:59), and 1 day and none since. A proof against an
-- L2OutputOracle has no game and waits 7 days. fct_bridge_withdrawal_daily counts both the same way.
-- dim_bridge_contract is scheduled, so it gives this model no ordering. Until its
-- first run has loaded the OP Stack contracts, this first statement fails the
-- run on mainnet, and the DELETE below never clears the table against an empty
-- registry. Other networks have no registry rows, and get no rows here.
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
portals AS (
    SELECT DISTINCT address, chain
    FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
    WHERE role = 'portal' AND protocol = 'op_stack'
),
proofs AS (
    SELECT
        pt.chain AS chain,
        withdrawal_hash,
        argMax(withdrawal_sender, (block_number, log_index)) AS withdrawal_sender,
        argMax(withdrawal_target, (block_number, log_index)) AS withdrawal_target,
        argMaxIf(withdrawal_value, (block_number, log_index), decoded) AS withdrawal_value,
        argMaxIf(withdrawal_gas_limit, (block_number, log_index), decoded) AS withdrawal_gas_limit,
        argMaxIf(withdrawal_data_size, (block_number, log_index), decoded) AS withdrawal_data_size,
        argMaxIf(nonce_version, (block_number, log_index), decoded) AS nonce_version,
        if(countIf(decoded) > 0, argMaxIf(hash_matches, (block_number, log_index), decoded), NULL) AS hash_matches,
        toUInt32(count()) AS proof_count,
        arraySort(groupUniqArrayIf(assumeNotNull(coalesce(proof_submitter, caller)), coalesce(proof_submitter, caller) IS NOT NULL)) AS proof_submitters,
        min(block_number) AS first_proven_block_number,
        argMin(block_date_time, (block_number, log_index)) AS first_proven_date_time,
        max(block_number) AS last_proven_block_number,
        argMax(block_date_time, (block_number, log_index)) AS last_proven_date_time,
        argMax(transaction_hash, (block_number, log_index)) AS last_proof_transaction_hash,
        -- argMax skips null values, and the latest proof may have no game.
        argMax(tuple(dispute_game_address), (block_number, log_index)).1 AS dispute_game_address,
        argMax(tuple(coalesce(dispute_game_factory, l2_output_oracle)), (block_number, log_index)).1 AS proof_source
    FROM {{ index .dep "{{transformation}}" "int_op_withdrawal_proof" "helpers" "from" }} AS w FINAL
    GLOBAL INNER JOIN portals AS pt ON pt.address = w.portal
    GROUP BY chain, withdrawal_hash
),
current_sources AS (
    -- Factories and L2OutputOracles each chain still uses.
    SELECT DISTINCT arrayJoin(arrayConcat([chain], shared_with)) AS served_chain, address
    FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
    WHERE role IN ('dispute_game_factory', 'l2_output_oracle') AND protocol = 'op_stack' AND end_block IS NULL
),
submitter_games AS (
    -- The portal keeps each submitter's latest proof of a withdrawal.
    SELECT
        pt.chain AS chain,
        withdrawal_hash,
        assumeNotNull(coalesce(proof_submitter, caller)) AS submitter,
        argMax(tuple(dispute_game_address), (block_number, log_index)).1 AS dispute_game_address
    FROM {{ index .dep "{{transformation}}" "int_op_withdrawal_proof" "helpers" "from" }} AS w FINAL
    GLOBAL INNER JOIN portals AS pt ON pt.address = w.portal
    WHERE coalesce(proof_submitter, caller) IS NOT NULL
    GROUP BY chain, withdrawal_hash, submitter
),
finalizations AS (
    SELECT
        pt.chain AS chain,
        withdrawal_hash,
        argMin(success, (block_number, log_index)) AS finalized_success,
        min(block_number) AS finalized_block_number,
        argMin(block_date_time, (block_number, log_index)) AS finalized_date_time,
        argMin(transaction_hash, (block_number, log_index)) AS finalized_transaction_hash,
        argMin(tuple(proof_submitter), (block_number, log_index)).1 AS finalized_proof_submitter
    FROM {{ index .dep "{{transformation}}" "int_op_withdrawal_finalization" "helpers" "from" }} AS e FINAL
    GLOBAL INNER JOIN portals AS pt ON pt.address = e.portal
    GROUP BY chain, withdrawal_hash
),
withdrawals AS (
    SELECT chain, withdrawal_hash FROM proofs
    UNION DISTINCT
    SELECT chain, withdrawal_hash FROM finalizations
),
checks AS (
    SELECT
        chain,
        withdrawal_hash,
        argMax(sent, checked_date_time) AS l2_sent,
        countIf(sent = false) > 0 AND countIf(sent = true) = 0 AS l2_sent_confirmed_false
    FROM {{ index .dep "{{transformation}}" "int_op_withdrawal_check" "helpers" "from" }}
    GROUP BY chain, withdrawal_hash
),
games AS (
    SELECT game_address, status, move_count, resolved_date_time, created_date_time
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
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    w.chain AS chain,
    w.withdrawal_hash AS withdrawal_hash,
    p.withdrawal_sender AS withdrawal_sender,
    p.withdrawal_target AS withdrawal_target,
    p.withdrawal_value AS withdrawal_value,
    p.withdrawal_gas_limit AS withdrawal_gas_limit,
    p.withdrawal_data_size AS withdrawal_data_size,
    p.nonce_version AS nonce_version,
    p.hash_matches AS hash_matches,
    ifNull(p.proof_count, 0) AS proof_count,
    ifNull(p.proof_submitters, []) AS proof_submitters,
    p.first_proven_block_number AS first_proven_block_number,
    p.first_proven_date_time AS first_proven_date_time,
    p.last_proven_block_number AS last_proven_block_number,
    p.last_proven_date_time AS last_proven_date_time,
    p.last_proof_transaction_hash AS last_proof_transaction_hash,
    if(f.finalized_proof_submitter IS NOT NULL, sg.dispute_game_address, p.dispute_game_address) AS dispute_game_address,
    g.status AS dispute_game_status,
    g.move_count AS dispute_game_move_count,
    p.dispute_game_address AS latest_proof_dispute_game_address,
    lg.status AS latest_proof_dispute_game_status,
    f.withdrawal_hash IS NOT NULL AS finalized,
    f.finalized_success AS finalized_success,
    f.finalized_block_number AS finalized_block_number,
    f.finalized_date_time AS finalized_date_time,
    f.finalized_transaction_hash AS finalized_transaction_hash,
    f.finalized_proof_submitter AS finalized_proof_submitter,
    c.l2_sent AS l2_sent,
    ifNull(c.l2_sent_confirmed_false, false) AS l2_sent_confirmed_false,
    NOT finalized AND p.proof_source IS NOT NULL AND ifNull(
        cs.address IS NULL
        OR arrayExists((t, u) -> t < fromUnixTimestamp({{ .task.start }}) AND (p.last_proven_date_time <= u OR ifNull(lg.created_date_time <= u, false)), cr.retired_times, cr.retired_untils)
        OR gv.blacklisted_date_time < fromUnixTimestamp({{ .task.start }})
        OR gv.not_respected,
        false) AS needs_reproof,
    NOT finalized AND NOT needs_reproof AND p.proof_source IS NOT NULL AND ifNull(
        p.last_proven_date_time + toIntervalSecond(
            if(p.dispute_game_address IS NULL OR w.chain != 'base' OR fromUnixTimestamp({{ .task.start }}) <= toDateTime('2026-05-26 19:59:59', 'UTC'), 604800, 86400)
        ) < fromUnixTimestamp({{ .task.start }})
        AND (
            p.dispute_game_address IS NULL
            OR (lg.status = 'defender_wins'
                AND lg.resolved_date_time + toIntervalSecond(
                    if(w.chain = 'base' AND fromUnixTimestamp({{ .task.start }}) > toDateTime('2026-05-26 19:59:59', 'UTC'), 0, 302400)
                ) < fromUnixTimestamp({{ .task.start }}))
        ),
        false)
        AS open_past_window
FROM withdrawals AS w
GLOBAL LEFT JOIN proofs AS p ON p.chain = w.chain AND p.withdrawal_hash = w.withdrawal_hash
GLOBAL LEFT JOIN finalizations AS f ON f.chain = w.chain AND f.withdrawal_hash = w.withdrawal_hash
GLOBAL LEFT JOIN checks AS c ON c.chain = w.chain AND c.withdrawal_hash = w.withdrawal_hash
GLOBAL LEFT JOIN submitter_games AS sg
    ON sg.chain = w.chain
    AND sg.withdrawal_hash = w.withdrawal_hash
    AND sg.submitter = f.finalized_proof_submitter
GLOBAL LEFT JOIN games AS g
    ON g.game_address = if(f.finalized_proof_submitter IS NOT NULL, sg.dispute_game_address, p.dispute_game_address)
GLOBAL LEFT JOIN games AS lg ON lg.game_address = p.dispute_game_address
GLOBAL LEFT JOIN current_sources AS cs ON cs.served_chain = w.chain AND cs.address = p.proof_source
GLOBAL LEFT JOIN game_validity AS gv ON gv.served_chain = w.chain AND gv.game_address = p.dispute_game_address
GLOBAL LEFT JOIN chain_retirements AS cr ON cr.served_chain = w.chain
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
