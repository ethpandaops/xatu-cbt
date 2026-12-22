---
table: int_lighter_proof_verification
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
  - "{{external}}.canonical_execution_traces"
  - "{{external}}.canonical_execution_logs"
  - "{{external}}.canonical_execution_block"
  - "{{transformation}}.dim_bridge_contract"
---
-- One row per proof the Lighter rollup contract accepted: each Verify(bytes,uint256[]) call it made to a
-- verifier that no reverted frame undid. purpose is
--   batch               a proof in a transaction that emitted BatchVerification
--   state_root_upgrade  a proof in a transaction that emitted StateRootUpdate, checked by the one-time
--                       verifier that authorises it
--   escape_hatch        a desert exit: a proof checked inside performDesert, by any of its signatures
--   other               any other proof the rollup checked
-- verifier is the contract called and verifier_implementation the code that ran: the verifier proxy
-- delegates to an implementation that upgrades replace, and other verifiers run their own code.
-- A batch proof's batch_number pairs the transaction's batch verifications with its batch proofs in order.
--
-- Purposes come from joins rather than IN conditions: ClickHouse pushes a filter on a column of a
-- reused CTE into it, where a GLOBAL IN on another CTE no longer matches.
--
-- dim_bridge_contract is scheduled, so it gives this model no bounds. Until its first run has loaded
-- Lighter's contracts, this first statement fails the interval on mainnet, and CBT retries it instead of
-- recording it with no rows. Other networks have no Lighter contracts and run with none.
SELECT throwIf(
    '{{ .env.NETWORK }}' = 'mainnet'
    AND (SELECT count() FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL WHERE chain = 'lighter') = 0,
    'dim_bridge_contract has no Lighter contracts yet'
);

INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
rollups AS (
    SELECT DISTINCT address
    FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
    WHERE chain = 'lighter' AND role = 'rollup'
),
verify_calls AS (
    SELECT block_number, transaction_index, transaction_hash, internal_index, action_from AS rollup,
        assumeNotNull(action_to) AS verifier, assumeNotNull(trace_address) AS frame
    FROM {{ index .dep "{{external}}" "canonical_execution_traces" "helpers" "from" }}
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND action_from GLOBAL IN (SELECT address FROM rollups)
        AND action_call_type = 'static_call'
        AND startsWith(action_input, '0x7e4f7a8a')
        AND trace_address IS NOT NULL
        AND ifNull(error, '') = ''
    LIMIT 1 BY block_number, transaction_hash, internal_index
),
transaction_frames AS (
    SELECT block_number, transaction_hash, action_from, assumeNotNull(action_to) AS callee,
        ifNull(trace_address, '') AS frame, action_call_type, ifNull(error, '') AS frame_error,
        substring(ifNull(action_input, ''), 1, 10) AS selector
    FROM {{ index .dep "{{external}}" "canonical_execution_traces" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND (block_number, transaction_hash) GLOBAL IN (SELECT block_number, transaction_hash FROM verify_calls)
        AND (trace_address IS NULL OR action_call_type = 'delegate_call' OR ifNull(error, '') != '')
),
-- Verify returns false rather than reverting, and the rollup then reverts its own frame, so a call
-- under any reverted frame checked a proof that did not count, even when a wrapper survived it.
reverted_frames AS (
    SELECT block_number, transaction_hash, groupArray(frame) AS frames
    FROM transaction_frames
    WHERE frame_error != ''
    GROUP BY block_number, transaction_hash
),
implementations AS (
    SELECT block_number, transaction_hash, frame, action_from, callee AS implementation, selector
    FROM transaction_frames
    WHERE action_call_type = 'delegate_call'
),
batch_events AS (
    SELECT block_number, transaction_hash,
        reinterpretAsUInt64(reverse(unhex(substring(assumeNotNull(data), 3, 64)))) AS batch_number,
        row_number() OVER (PARTITION BY block_number, transaction_hash ORDER BY log_index) AS position
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND address GLOBAL IN (SELECT address FROM rollups)
        AND topic0 = '0x5c836e1ff20ea85c52b6e3d2ef0124d3304bf3b37cc8fb0e2c84ae7d44c0593e'
),
batch_transactions AS (
    SELECT DISTINCT block_number, transaction_hash
    FROM batch_events
),
state_root_transactions AS (
    SELECT DISTINCT block_number, transaction_hash
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND address GLOBAL IN (SELECT address FROM rollups)
        AND topic0 = '0x645e0b8f839353842bdac87abd27fc8bdda536e0731cdb7cc75e4f0740b575ac'
),
calls AS (
    SELECT
        v.block_number AS block_number,
        v.transaction_index AS transaction_index,
        v.transaction_hash AS transaction_hash,
        v.internal_index AS internal_index,
        v.rollup AS rollup,
        v.verifier AS verifier,
        multiIf(
            bt.transaction_hash IS NOT NULL, 'batch',
            s.transaction_hash IS NOT NULL, 'state_root_upgrade',
            p.selector IN ('0x377d4194', '0xc157483d', '0x2a223492'), 'escape_hatch',
            'other'
        ) AS purpose,
        coalesce(i.implementation, v.verifier) AS verifier_implementation,
        row_number() OVER (PARTITION BY v.block_number, v.transaction_hash, purpose ORDER BY v.internal_index) AS position
    FROM verify_calls AS v
    GLOBAL LEFT JOIN implementations AS i
        ON i.block_number = v.block_number
        AND i.transaction_hash = v.transaction_hash
        AND i.frame = concat(v.frame, '_0')
        AND i.action_from = v.verifier
    GLOBAL LEFT JOIN implementations AS p
        ON p.block_number = v.block_number
        AND p.transaction_hash = v.transaction_hash
        AND p.frame = arrayStringConcat(arrayPopBack(splitByChar('_', v.frame)), '_')
        AND p.action_from = v.rollup
    GLOBAL LEFT JOIN batch_transactions AS bt
        ON bt.block_number = v.block_number
        AND bt.transaction_hash = v.transaction_hash
    GLOBAL LEFT JOIN state_root_transactions AS s
        ON s.block_number = v.block_number
        AND s.transaction_hash = v.transaction_hash
    GLOBAL LEFT JOIN reverted_frames AS r
        ON r.block_number = v.block_number
        AND r.transaction_hash = v.transaction_hash
    WHERE NOT arrayExists(f -> f = '' OR startsWith(concat(v.frame, '_'), concat(f, '_')), r.frames)
),
blocks AS (
    SELECT block_number, block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    'lighter' AS chain,
    toUInt32(c.block_number) AS block_number,
    b.block_date_time AS block_date_time,
    toUInt32(c.transaction_index) AS transaction_index,
    c.transaction_hash AS transaction_hash,
    c.internal_index AS internal_index,
    c.rollup AS rollup,
    c.purpose AS purpose,
    e.batch_number AS batch_number,
    c.verifier AS verifier,
    c.verifier_implementation AS verifier_implementation
FROM calls AS c
GLOBAL INNER JOIN blocks AS b ON c.block_number = b.block_number
GLOBAL LEFT JOIN batch_events AS e
    ON e.block_number = c.block_number
    AND e.transaction_hash = c.transaction_hash
    AND e.position = c.position
    AND c.purpose = 'batch'
SETTINGS join_use_nulls = 1
