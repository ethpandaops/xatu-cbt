---
table: int_op_withdrawal_proof
type: incremental
interval:
  type: block
  max: 50000
fill:
  direction: "head"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 30s"
tags:
  - execution
  - bridge
dependencies:
  - "{{transformation}}.int_op_portal_event"
  - "{{external}}.canonical_execution_traces"
---
-- One row per WithdrawalProven event, joined with the
-- WithdrawalProvenExtension1 event the portal emits right after it, and with the
-- proveWithdrawalTransaction call that made it.
--
-- The call is found in the traces, so proofs made through other contracts are
-- decoded too. Its first argument is the withdrawal tuple (nonce, sender,
-- target, value, gasLimit, data). The tuple's bytes in the calldata are exactly
-- abi.encode of those six values, which is what the portal hashes, so
-- hash_matches re-hashes them and compares with the event. A transaction can
-- prove the same withdrawal more than once, so the n-th call for a withdrawal
-- goes with its n-th event. Calls under a reverted frame emitted no event and are
-- left out.
--
-- The second argument indexes the portal's DisputeGameFactory once the chain has
-- fault proofs, and its L2OutputOracle before. The portal looks it up during the
-- call, with gameAtIndex(uint256) on the factory, which returns the game type,
-- timestamp and game address, or getL2Output(uint256) on the oracle, so the
-- trace names the factory or oracle and the game the proof used.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
proofs AS (
    SELECT block_number, block_date_time, transaction_index, transaction_hash, log_index, portal,
        assumeNotNull(withdrawal_hash) AS withdrawal_hash,
        assumeNotNull(from_address) AS withdrawal_sender,
        assumeNotNull(to_address) AS withdrawal_target,
        row_number() OVER (PARTITION BY transaction_hash, withdrawal_hash ORDER BY log_index) AS nth_proof
    FROM {{ index .dep "{{transformation}}" "int_op_portal_event" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND event_name = 'withdrawal_proven'
),
extensions AS (
    SELECT block_number, transaction_hash, log_index, assumeNotNull(withdrawal_hash) AS withdrawal_hash, proof_submitter
    FROM {{ index .dep "{{transformation}}" "int_op_portal_event" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND event_name = 'withdrawal_proven_extension1'
),
frames AS (
    SELECT
        block_number,
        transaction_hash,
        internal_index,
        action_from,
        action_to,
        action_call_type,
        ifNull(action_input, '') AS input,
        result_output,
        ifNull(error, '') != '' AS failed,
        if(ifNull(trace_address, '') = '', '', concat(trace_address, '_')) AS frame_path,
        groupArrayIf(frame_path, failed) OVER (PARTITION BY transaction_hash) AS failed_paths
    FROM (
        SELECT *
        FROM {{ index .dep "{{external}}" "canonical_execution_traces" "helpers" "from" }}
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND (block_number, transaction_hash) GLOBAL IN (SELECT block_number, transaction_hash FROM proofs)
        LIMIT 1 BY block_number, transaction_hash, internal_index
    )
),
calls AS (
    SELECT
        block_number,
        transaction_hash,
        internal_index,
        frame_path,
        action_from AS caller,
        assumeNotNull(action_to) AS portal,
        input,
        -- Hex position of the withdrawal tuple, from the offset in the first argument.
        11 + 2 * reinterpretAsUInt64(reverse(unhex(substring(input, 59, 16)))) AS t,
        reinterpretAsUInt64(reverse(unhex(substring(input, t + 432, 16)))) AS data_size,
        lower(concat('0x', hex(keccak256(unhex(substring(input, t, 448 + 64 * intDiv(data_size + 31, 32))))))) AS computed_hash,
        reinterpretAsUInt256(reverse(unhex(substring(input, t, 64)))) AS withdrawal_nonce,
        reinterpretAsUInt16(reverse(unhex(substring(input, t, 4)))) AS nonce_version,
        reinterpretAsUInt256(reverse(unhex(substring(input, t + 192, 64)))) AS withdrawal_value,
        reinterpretAsUInt256(reverse(unhex(substring(input, t + 256, 64)))) AS withdrawal_gas_limit,
        if(data_size >= 4, lower(concat('0x', substring(input, t + 448, 8))), NULL) AS withdrawal_data_selector,
        reinterpretAsUInt64(reverse(unhex(substring(input, 123, 16)))) AS proof_index,
        row_number() OVER (PARTITION BY transaction_hash, portal, computed_hash ORDER BY internal_index) AS nth_call,
        count() OVER (PARTITION BY transaction_hash, portal) AS portal_calls
    FROM frames
    WHERE action_call_type = 'call'
        AND startsWith(input, '0x4870496f')
        AND NOT arrayExists(path -> startsWith(frame_path, path), failed_paths)
        -- The tuple offset and the data length must point inside the calldata.
        AND length(input) >= 11 + 64 * 4
        AND t + 448 + 2 * data_size <= length(input) + 1
),
lookups AS (
    SELECT
        c.transaction_hash AS transaction_hash,
        c.internal_index AS internal_index,
        anyIf(f.action_to, startsWith(f.input, '0xbb8aa1fc')) AS dispute_game_factory,
        anyIf(lower(concat('0x', substring(assumeNotNull(f.result_output), 155, 40))), startsWith(f.input, '0xbb8aa1fc')) AS dispute_game_address,
        anyIf(f.action_to, startsWith(f.input, '0xa25ae557')) AS l2_output_oracle
    FROM calls AS c
    GLOBAL INNER JOIN (
        SELECT transaction_hash, frame_path, action_from, action_to, input, result_output
        FROM frames
        WHERE action_call_type = 'static_call'
            AND (startsWith(input, '0xbb8aa1fc') OR startsWith(input, '0xa25ae557'))
            AND NOT failed
            AND length(ifNull(result_output, '')) >= 194
    ) AS f ON f.transaction_hash = c.transaction_hash AND f.action_from = c.portal
    WHERE startsWith(f.frame_path, c.frame_path)
    GROUP BY c.transaction_hash, c.internal_index
),
decoded AS (
    -- Each proof's call: the n-th call whose withdrawal re-hashes to the event's
    -- hash for its n-th event, or else the only call to the portal in the
    -- transaction.
    SELECT p.block_number AS block_number, p.transaction_hash AS transaction_hash, p.log_index AS log_index,
        count() AS calls,
        max(c.computed_hash = p.withdrawal_hash AND c.nth_call = p.nth_proof) AS hash_matches,
        argMax(
            tuple(c.internal_index, c.caller, c.withdrawal_nonce, c.nonce_version, c.withdrawal_value, c.withdrawal_gas_limit,
                c.data_size, c.withdrawal_data_selector, c.proof_index),
            c.computed_hash = p.withdrawal_hash AND c.nth_call = p.nth_proof
        ) AS call
    FROM proofs AS p
    GLOBAL INNER JOIN calls AS c
        ON c.block_number = p.block_number
        AND c.transaction_hash = p.transaction_hash
        AND c.portal = p.portal
    GROUP BY p.block_number, p.transaction_hash, p.log_index
    HAVING hash_matches OR max(c.portal_calls) = 1
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    p.block_number AS block_number,
    p.block_date_time AS block_date_time,
    p.transaction_index AS transaction_index,
    p.transaction_hash AS transaction_hash,
    p.log_index AS log_index,
    p.portal AS portal,
    p.withdrawal_hash AS withdrawal_hash,
    p.withdrawal_sender AS withdrawal_sender,
    p.withdrawal_target AS withdrawal_target,
    e.proof_submitter AS proof_submitter,
    if(decoded, d.call.2, NULL) AS caller,
    d.calls IS NOT NULL AS decoded,
    ifNull(d.hash_matches, false) AS hash_matches,
    if(decoded, d.call.3, NULL) AS withdrawal_nonce,
    if(decoded, d.call.4, NULL) AS nonce_version,
    if(decoded, d.call.5, NULL) AS withdrawal_value,
    if(decoded, d.call.6, NULL) AS withdrawal_gas_limit,
    if(decoded, toUInt32(d.call.7), NULL) AS withdrawal_data_size,
    if(decoded, d.call.8, NULL) AS withdrawal_data_selector,
    if(decoded, d.call.9, NULL) AS proof_index,
    nullIf(l.dispute_game_factory, '') AS dispute_game_factory,
    nullIf(l.dispute_game_address, '') AS dispute_game_address,
    nullIf(l.l2_output_oracle, '') AS l2_output_oracle
FROM proofs AS p
GLOBAL LEFT JOIN extensions AS e
    ON e.block_number = p.block_number
    AND e.transaction_hash = p.transaction_hash
    AND e.withdrawal_hash = p.withdrawal_hash
    AND e.log_index = p.log_index + 1
GLOBAL LEFT JOIN decoded AS d
    ON d.block_number = p.block_number
    AND d.transaction_hash = p.transaction_hash
    AND d.log_index = p.log_index
GLOBAL LEFT JOIN lookups AS l
    ON l.transaction_hash = p.transaction_hash
    AND l.internal_index = d.call.1
SETTINGS join_use_nulls = 1
