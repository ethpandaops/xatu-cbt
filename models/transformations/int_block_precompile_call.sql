---
table: int_block_precompile_call
type: incremental
interval:
  type: block
  max: 1000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 30s"
tags:
  - execution
  - call
  - precompile
dependencies:
  - "{{transformation}}.int_transaction_call_frame"
  - "{{external}}.canonical_execution_traces"
---
-- Calls to precompiles in a block, per precompile, caller and calling code, including calls made deep inside a
-- transaction. canonical_execution_traces has no frame for a call into a precompile, but the structlog frames behind
-- int_transaction_call_frame do, one frame per CALL-family opcode that returned without entering code.
--
-- caller_address is the execution context, as geth's callTracer reports it: walking up from the frame that made
-- the call, the first frame not entered by DELEGATECALL or CALLCODE (a proxy, not its implementation, and an EIP-7702
-- account, not its delegate). code_address is the code that made the call: the target of the calling frame.
-- For an EIP-7702 account both are the account itself: frames do not record the delegate whose code ran.
-- A contract-creation transaction's root frame can lack a target in int_transaction_call_frame (on mainnet for
-- every creation in blocks 24,120,001 to 24,699,999), so it is taken from the creation's trace instead. Both are
-- empty only for calls made by the constructor of a creation that failed, which created nothing.
--
-- Frames cannot tell a failed precompile call from a successful one, and carry no input, so modexp moduli are not
-- here. Calls sent directly by a transaction (depth 0) are left out. Blocks missing from int_transaction_call_frame
-- are missing here too, and read as no calls.
--
-- On mainnet, structlog frames hold precompile calls only from block 23,272,871: earlier frames miss nearly all
-- of them, so blocks before it are not written and must be read as missing, not as zero. 0x100 is P-256
-- verification (EIP-7951) only from OSAKA_BLOCK_NUMBER (23,935,694 on mainnet, 1,507,304 on hoodi, 0 for
-- networks that start at Osaka), and earlier calls to it reached an empty account and are left out. Other networks' structlog frames carry precompile calls from their start (hoodi from 900,001).
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    [
        '0x0000000000000000000000000000000000000001', '0x0000000000000000000000000000000000000002',
        '0x0000000000000000000000000000000000000003', '0x0000000000000000000000000000000000000004',
        '0x0000000000000000000000000000000000000005', '0x0000000000000000000000000000000000000006',
        '0x0000000000000000000000000000000000000007', '0x0000000000000000000000000000000000000008',
        '0x0000000000000000000000000000000000000009', '0x000000000000000000000000000000000000000a',
        '0x000000000000000000000000000000000000000b', '0x000000000000000000000000000000000000000c',
        '0x000000000000000000000000000000000000000d', '0x000000000000000000000000000000000000000e',
        '0x000000000000000000000000000000000000000f', '0x0000000000000000000000000000000000000010',
        '0x0000000000000000000000000000000000000011'
    ] AS precompiles,
    '0x0000000000000000000000000000000000000100' AS p256_verify,
    if('{{ .env.NETWORK }}' = 'mainnet', 23272871, 0) AS first_covered_block,
    {{ default "0" .env.OSAKA_BLOCK_NUMBER }} AS osaka_block,
frames AS (
    SELECT
        block_number,
        transaction_hash,
        transaction_index,
        call_frame_id,
        parent_call_frame_id,
        depth,
        lower(ifNull(target_address, '')) AS target,
        call_type,
        gas,
        depth > 0
            AND (has(precompiles, target) OR (target = p256_verify AND block_number >= osaka_block)) AS is_precompile_call
    FROM {{ index .dep "{{transformation}}" "int_transaction_call_frame" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN greatest({{ .bounds.start }}, first_covered_block) AND {{ .bounds.end }}
),
-- The contract each creation transaction created, for root frames stored without a target.
created AS (
    SELECT
        block_number,
        transaction_hash,
        lower(ifNull(argMax(result_address, updated_date_time), '')) AS created_address
    FROM {{ index .dep "{{external}}" "canonical_execution_traces" "helpers" "from" }}
    WHERE block_number BETWEEN greatest({{ .bounds.start }}, first_covered_block) AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND internal_index = 1
        AND action_type = 'create'
        AND (block_number, transaction_hash) GLOBAL IN (
            SELECT block_number, transaction_hash FROM frames WHERE call_frame_id = 0 AND target = ''
        )
    GROUP BY block_number, transaction_hash
),
-- Calls collapsed per calling frame, since a frame can call a precompile thousands of times.
calls AS (
    SELECT
        block_number,
        transaction_hash,
        any(transaction_index) AS transaction_index,
        assumeNotNull(parent_call_frame_id) AS parent_id,
        target AS precompile_address,
        count() AS call_count,
        min(call_frame_id) AS first_call_frame_id,
        sum(gas) AS gas
    FROM frames
    WHERE is_precompile_call
    GROUP BY block_number, transaction_hash, parent_id, precompile_address
),
-- The code and execution context of every frame that called a precompile, resolved once per frame inside its
-- transaction's call tree. A frame has at most depth ancestors, so depth + 1 steps always reach the context.
contexts AS (
    SELECT
        block_number,
        transaction_hash,
        arrayMap((id, target) -> if(id = 0 AND target = '', created_address, target), ids, raw_targets) AS targets,
        arrayJoin(arrayMap(
            frame_id -> (
                frame_id,
                targets[indexOf(ids, frame_id)],
                targets[indexOf(ids, arrayFold(
                    (state, step) -> if(
                        state.2,
                        state,
                        if(
                            call_types[indexOf(ids, state.1)] IN ('DELEGATECALL', 'CALLCODE'),
                            (parents[indexOf(ids, state.1)], false),
                            (state.1, true)
                        )
                    ),
                    range(depths[indexOf(ids, frame_id)] + 1),
                    (frame_id, false)
                ).1)]
            ),
            calling_ids
        )) AS resolved,
        resolved.1 AS parent_id,
        resolved.2 AS code_address,
        resolved.3 AS caller_address
    FROM (
        SELECT
            block_number,
            transaction_hash,
            groupArray(call_frame_id) AS ids,
            groupArray(ifNull(parent_call_frame_id, 0)) AS parents,
            groupArray(depth) AS depths,
            groupArray(target) AS raw_targets,
            groupArray(call_type) AS call_types,
            groupUniqArrayIf(assumeNotNull(parent_call_frame_id), is_precompile_call) AS calling_ids
        FROM frames
        WHERE (block_number, transaction_hash) GLOBAL IN (SELECT block_number, transaction_hash FROM calls)
        GROUP BY block_number, transaction_hash
    ) AS tree
    GLOBAL LEFT JOIN created USING (block_number, transaction_hash)
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    c.block_number AS block_number,
    c.precompile_address AS precompile_address,
    x.caller_address AS caller_address,
    x.code_address AS code_address,
    toUInt32(sum(c.call_count)) AS call_count,
    toUInt32(uniqExact(c.transaction_hash)) AS transaction_count,
    argMin(c.transaction_hash, (c.transaction_index, c.first_call_frame_id)) AS first_transaction_hash,
    sum(c.gas) AS gas
FROM calls AS c
GLOBAL INNER JOIN contexts AS x
    ON c.block_number = x.block_number AND c.transaction_hash = x.transaction_hash AND c.parent_id = x.parent_id
GROUP BY block_number, precompile_address, caller_address, code_address
