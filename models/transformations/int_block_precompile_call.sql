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
---
-- Calls to precompiles in a block, per precompile, caller and calling code, including calls made deep inside a
-- transaction. canonical_execution_traces has no frame for a call into a precompile, but the structlog frames behind
-- int_transaction_call_frame do, one frame per CALL-family opcode that returned without entering code.
--
-- caller_address is the execution context, as geth's callTracer reports it: walking up from the frame that made
-- the call, the first frame not entered by DELEGATECALL or CALLCODE (a proxy, not its implementation, and an EIP-7702
-- account, not its delegate). code_address is the code that made the call: the target of the calling frame.
-- Either is empty only when that frame has no target, as happens for some transactions that create a contract.
--
-- Frames cannot tell a failed precompile call from a successful one, and carry no input, so modexp moduli are not
-- here. Calls sent directly by a transaction (depth 0) are left out.
--
-- On mainnet, structlog frames hold precompile calls only from block 23,272,871: earlier frames miss nearly all
-- of them, so blocks before it are not written and must be read as missing, not as zero. 0x100 is P-256
-- verification (EIP-7951) only from Osaka (block 23,935,694 on mainnet, OSAKA_BLOCK_NUMBER elsewhere), and
-- earlier calls to it reached an empty account and are left out.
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
    if('{{ .env.NETWORK }}' = 'mainnet', 23935694, {{ default "0" .env.OSAKA_BLOCK_NUMBER }}) AS osaka_block,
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
        gas
    FROM {{ index .dep "{{transformation}}" "int_transaction_call_frame" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN greatest({{ .bounds.start }}, first_covered_block) AND {{ .bounds.end }}
),
calls AS (
    SELECT
        block_number,
        transaction_hash,
        transaction_index,
        call_frame_id,
        assumeNotNull(parent_call_frame_id) AS parent_id,
        depth,
        target AS precompile_address,
        gas
    FROM frames
    WHERE depth > 0
        AND (has(precompiles, target) OR (target = p256_verify AND block_number >= osaka_block))
),
-- The call tree of every transaction that called a precompile, to walk up from each call.
trees AS (
    SELECT
        block_number,
        transaction_hash,
        groupArray(call_frame_id) AS ids,
        groupArray(ifNull(parent_call_frame_id, 0)) AS parents,
        groupArray(target) AS targets,
        groupArray(call_type) AS call_types
    FROM frames
    WHERE (block_number, transaction_hash) GLOBAL IN (SELECT block_number, transaction_hash FROM calls)
    GROUP BY block_number, transaction_hash
),
resolved AS (
    SELECT
        c.block_number AS block_number,
        c.transaction_hash AS transaction_hash,
        c.transaction_index AS transaction_index,
        c.call_frame_id AS call_frame_id,
        c.precompile_address AS precompile_address,
        c.gas AS gas,
        t.targets[indexOf(t.ids, c.parent_id)] AS code_address,
        -- A frame has at most depth ancestors, so depth steps always reach the context.
        arrayFold(
            (state, step) -> if(
                state.2,
                state,
                if(
                    t.call_types[indexOf(t.ids, state.1)] IN ('DELEGATECALL', 'CALLCODE'),
                    (t.parents[indexOf(t.ids, state.1)], false),
                    (state.1, true)
                )
            ),
            range(c.depth),
            (c.parent_id, false)
        ).1 AS context_id,
        t.targets[indexOf(t.ids, context_id)] AS caller_address
    FROM calls AS c
    GLOBAL INNER JOIN trees AS t
        ON c.block_number = t.block_number AND c.transaction_hash = t.transaction_hash
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    block_number,
    precompile_address,
    caller_address,
    code_address,
    toUInt32(count()) AS call_count,
    toUInt32(uniqExact(transaction_hash)) AS transaction_count,
    argMin(transaction_hash, (transaction_index, call_frame_id)) AS first_transaction_hash,
    sum(gas) AS gas
FROM resolved
GROUP BY block_number, precompile_address, caller_address, code_address
