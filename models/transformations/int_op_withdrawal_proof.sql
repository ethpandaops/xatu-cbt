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
  - "{{transformation}}.dim_bridge_contract"
---
-- One row per WithdrawalProven event, joined with the
-- WithdrawalProvenExtension1 event the portal emits right after it, and with the
-- proveWithdrawalTransaction call that made it.
--
-- The call is found in the traces, so proofs made through other contracts are
-- decoded too. Its first argument is the withdrawal tuple (nonce, sender,
-- target, value, gasLimit, data). The tuple's bytes in the calldata are exactly
-- abi.encode of those six values, which is what the portal hashes, so
-- hash_matches re-hashes them and compares with the event.
--
-- The second argument indexes the portal's DisputeGameFactory once the chain
-- has fault proofs, and its L2OutputOracle before. dim_bridge_contract says
-- which factory the portal used at the proof's block.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
proofs AS (
    SELECT chain, block_number, block_date_time, transaction_index, transaction_hash, log_index, portal,
        assumeNotNull(withdrawal_hash) AS withdrawal_hash,
        assumeNotNull(from_address) AS withdrawal_sender,
        assumeNotNull(to_address) AS withdrawal_target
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
calls AS (
    SELECT
        block_number,
        transaction_hash,
        action_from AS caller,
        assumeNotNull(action_input) AS input,
        -- Hex position of the withdrawal tuple, from the offset in the first argument.
        11 + 2 * reinterpretAsUInt64(reverse(unhex(substring(input, 59, 16)))) AS t,
        reinterpretAsUInt64(reverse(unhex(substring(input, t + 432, 16)))) AS data_size,
        lower(concat('0x', hex(keccak256(unhex(substring(input, t, 448 + 64 * intDiv(data_size + 31, 32))))))) AS computed_hash,
        reinterpretAsUInt256(reverse(unhex(substring(input, t, 64)))) AS withdrawal_nonce,
        reinterpretAsUInt16(reverse(unhex(substring(input, t, 4)))) AS nonce_version,
        reinterpretAsUInt256(reverse(unhex(substring(input, t + 192, 64)))) AS withdrawal_value,
        reinterpretAsUInt64(reverse(unhex(substring(input, t + 304, 16)))) AS withdrawal_gas_limit,
        if(data_size >= 4, lower(concat('0x', substring(input, t + 448, 8))), NULL) AS withdrawal_data_selector,
        reinterpretAsUInt64(reverse(unhex(substring(input, 123, 16)))) AS proof_index
    FROM {{ index .dep "{{external}}" "canonical_execution_traces" "helpers" "from" }}
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND (block_number, transaction_hash) GLOBAL IN (SELECT block_number, transaction_hash FROM proofs)
        AND action_to GLOBAL IN (SELECT DISTINCT portal FROM proofs)
        AND startsWith(action_input, '0x4870496f')
        AND (error IS NULL OR error = '')
        -- The tuple offset and the data length must point inside the calldata.
        AND length(action_input) >= 11 + 64 * 4
),
decoded AS (
    -- The call that made each proof: the one whose withdrawal re-hashes to the
    -- event's hash, or else the only proveWithdrawalTransaction call in the
    -- transaction.
    SELECT p.block_number AS block_number, p.transaction_hash AS transaction_hash, p.log_index AS log_index,
        countIf(c.input != '') AS calls,
        countIf(c.computed_hash = p.withdrawal_hash) > 0 AS hash_matches,
        argMax(c.caller, c.computed_hash = p.withdrawal_hash) AS caller,
        argMax(c.withdrawal_nonce, c.computed_hash = p.withdrawal_hash) AS withdrawal_nonce,
        argMax(c.nonce_version, c.computed_hash = p.withdrawal_hash) AS nonce_version,
        argMax(c.withdrawal_value, c.computed_hash = p.withdrawal_hash) AS withdrawal_value,
        argMax(c.withdrawal_gas_limit, c.computed_hash = p.withdrawal_hash) AS withdrawal_gas_limit,
        argMax(c.data_size, c.computed_hash = p.withdrawal_hash) AS data_size,
        argMax(c.withdrawal_data_selector, c.computed_hash = p.withdrawal_hash) AS withdrawal_data_selector,
        argMax(c.proof_index, c.computed_hash = p.withdrawal_hash) AS proof_index
    FROM proofs AS p
    GLOBAL INNER JOIN (
        SELECT * FROM calls WHERE t + 448 + 2 * data_size <= length(input) + 1
    ) AS c ON c.block_number = p.block_number AND c.transaction_hash = p.transaction_hash
    GROUP BY p.block_number, p.transaction_hash, p.log_index
    HAVING hash_matches OR calls = 1
),
factories AS (
    SELECT arrayJoin(arrayConcat([chain], shared_with)) AS served_chain, address, start_block, end_block
    FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
    WHERE role = 'dispute_game_factory' AND protocol = 'op_stack'
),
proof_factory AS (
    SELECT p.block_number, p.transaction_hash, p.log_index,
        argMax(f.address, f.start_block) AS factory
    FROM proofs AS p
    GLOBAL INNER JOIN factories AS f ON f.served_chain = p.chain
    WHERE p.block_number >= f.start_block AND p.block_number <= ifNull(f.end_block, 4294967295)
    GROUP BY p.block_number, p.transaction_hash, p.log_index
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    p.chain AS chain,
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
    d.caller AS caller,
    ifNull(d.calls, 0) > 0 AS decoded,
    ifNull(d.hash_matches, false) AS hash_matches,
    if(decoded, d.withdrawal_nonce, NULL) AS withdrawal_nonce,
    if(decoded, d.nonce_version, NULL) AS nonce_version,
    if(decoded, d.withdrawal_value, NULL) AS withdrawal_value,
    if(decoded, d.withdrawal_gas_limit, NULL) AS withdrawal_gas_limit,
    if(decoded, toUInt32(d.data_size), NULL) AS withdrawal_data_size,
    if(decoded, d.withdrawal_data_selector, NULL) AS withdrawal_data_selector,
    nullIf(pf.factory, '') AS dispute_game_factory,
    if(decoded AND dispute_game_factory IS NOT NULL, d.proof_index, NULL) AS dispute_game_index,
    if(decoded AND dispute_game_factory IS NULL, d.proof_index, NULL) AS l2_output_index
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
GLOBAL LEFT JOIN proof_factory AS pf
    ON pf.block_number = p.block_number
    AND pf.transaction_hash = p.transaction_hash
    AND pf.log_index = p.log_index
SETTINGS join_use_nulls = 1
