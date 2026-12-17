---
table: fct_op_withdrawal
type: scheduled
schedule: "@every 10m"
tags:
  - execution
  - bridge
dependencies:
  - "{{transformation}}.int_op_withdrawal_proof"
  - "{{transformation}}.int_op_portal_event"
  - "{{transformation}}.fct_op_dispute_game"
  - "{{transformation}}.int_op_withdrawal_check"
---
-- The current state of every OP Stack withdrawal seen on L1: one row per chain
-- and withdrawal hash, from every proof and the finalization, with the state of
-- the dispute game its latest proof used. A withdrawal finalized with no proof
-- in the table, such as one proven before the proofs were processed, still gets
-- a row. Each run rewrites every withdrawal, so later proofs, finalizations and
-- game resolutions are picked up.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
proofs AS (
    SELECT
        chain,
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
        argMax(dispute_game_factory, (block_number, log_index)) AS dispute_game_factory,
        argMax(dispute_game_index, (block_number, log_index)) AS dispute_game_index
    FROM {{ index .dep "{{transformation}}" "int_op_withdrawal_proof" "helpers" "from" }} FINAL
    GROUP BY chain, withdrawal_hash
),
finalizations AS (
    SELECT
        chain,
        assumeNotNull(withdrawal_hash) AS withdrawal_hash,
        argMin(success, (block_number, log_index)) AS finalized_success,
        min(block_number) AS finalized_block_number,
        argMin(block_date_time, (block_number, log_index)) AS finalized_date_time,
        argMin(transaction_hash, (block_number, log_index)) AS finalized_transaction_hash
    FROM {{ index .dep "{{transformation}}" "int_op_portal_event" "helpers" "from" }} FINAL
    WHERE event_name = 'withdrawal_finalized' AND withdrawal_hash IS NOT NULL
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
    SELECT factory, game_index, game_address, status, move_count
    FROM {{ index .dep "{{transformation}}" "fct_op_dispute_game" "helpers" "from" }} FINAL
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
    g.game_address AS dispute_game_address,
    g.status AS dispute_game_status,
    g.move_count AS dispute_game_move_count,
    f.withdrawal_hash IS NOT NULL AS finalized,
    f.finalized_success AS finalized_success,
    f.finalized_block_number AS finalized_block_number,
    f.finalized_date_time AS finalized_date_time,
    f.finalized_transaction_hash AS finalized_transaction_hash,
    c.l2_sent AS l2_sent,
    ifNull(c.l2_sent_confirmed_false, false) AS l2_sent_confirmed_false
FROM withdrawals AS w
GLOBAL LEFT JOIN proofs AS p ON p.chain = w.chain AND p.withdrawal_hash = w.withdrawal_hash
GLOBAL LEFT JOIN finalizations AS f ON f.chain = w.chain AND f.withdrawal_hash = w.withdrawal_hash
GLOBAL LEFT JOIN checks AS c ON c.chain = w.chain AND c.withdrawal_hash = w.withdrawal_hash
GLOBAL LEFT JOIN games AS g ON g.factory = p.dispute_game_factory AND g.game_index = p.dispute_game_index
SETTINGS join_use_nulls = 1
