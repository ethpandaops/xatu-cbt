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
-- failed_call_count, input_bytes and modexp_moduli come from what structlog_agg records on each call's frame. A
-- row is incomplete, with NULL in the first two, when any of its calls has no recorded outcome or input size, or is
-- a modexp call with no recorded input (processed before structlog_agg recorded them, or traced over RPC). Its
-- modexp_moduli can then be empty or partial and reads as unknown. A modulus is
-- read as modexp reads it: three 32-byte big-endian lengths, then base, exponent and modulus, zero-padded past the
-- end of the input. Failed calls add their modulus too. Calls with an empty modulus add none, nor do calls with a
-- length above 1024 bytes, which fail from Osaka (EIP-7823) and whose input structlog_agg keeps only in part.
-- Calls sent directly by a transaction (depth 0) are left out. Blocks missing from int_transaction_call_frame are
-- missing here too, and read as no calls.
--
-- On mainnet, structlog frames hold precompile calls only from block 23,272,871: earlier frames miss nearly all
-- of them, so blocks before it are not written and must be read as missing, not as zero. 0x100 is P-256
-- verification (EIP-7951) only from OSAKA_BLOCK_NUMBER (23,935,694 on mainnet, 1,507,304 on hoodi, 0 for
-- networks that start at Osaka), and earlier calls to it reached an empty account and are left out. Other
-- networks' structlog frames carry precompile calls from their start (hoodi from 900,001).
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
    '0x0000000000000000000000000000000000000005' AS modexp,
    if('{{ .env.NETWORK }}' = 'mainnet', 23272871, 0) AS first_covered_block,
    {{ default "0" .env.OSAKA_BLOCK_NUMBER }} AS osaka_block,
frames AS (
    SELECT
        block_number,
        transaction_hash,
        transaction_index,
        call_frame_id,
        ifNull(parent_call_frame_id, 0) AS parent_id,
        depth,
        lower(ifNull(target_address, '')) AS target,
        call_type,
        gas,
        depth > 0
            AND (has(precompiles, target) OR (target = p256_verify AND block_number >= osaka_block)) AS is_precompile_call,
        precompile_success,
        precompile_input_size,
        -- Lengths are capped at 1025 before narrowing, so a declared length of up to 2^256 - 1 cannot wrap.
        precompile_input IS NOT NULL AS has_input,
        unhex(substring(ifNull(precompile_input, ''), 3)) AS modexp_input,
        toUInt64(least(reinterpretAsUInt256(reverse(rightPad(substring(modexp_input, 1, 32), 32, unhex('00')))), 1025)) AS base_length,
        toUInt64(least(reinterpretAsUInt256(reverse(rightPad(substring(modexp_input, 33, 32), 32, unhex('00')))), 1025)) AS exponent_length,
        toUInt64(least(reinterpretAsUInt256(reverse(rightPad(substring(modexp_input, 65, 32), 32, unhex('00')))), 1025)) AS modulus_length,
        if(
            is_precompile_call AND target = modexp AND precompile_input IS NOT NULL
                AND base_length <= 1024 AND exponent_length <= 1024 AND modulus_length BETWEEN 1 AND 1024,
            concat('0x', lower(hex(rightPad(
                substring(modexp_input, 97 + base_length + exponent_length, modulus_length),
                modulus_length,
                unhex('00')
            )))),
            NULL
        ) AS modulus
    FROM {{ index .dep "{{transformation}}" "int_transaction_call_frame" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN greatest({{ .bounds.start }}, first_covered_block) AND {{ .bounds.end }}
),
-- The contract each creation transaction created, for root frames stored without a target. A creation that
-- failed created nothing, even when its trace names the address it would have had.
created AS (
    SELECT
        block_number,
        transaction_hash,
        argMax((result_address, error), updated_date_time) AS root,
        lower(if(root.2 IS NULL, ifNull(root.1, ''), '')) AS created_address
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
-- One row per transaction that called a precompile: its frames that run code, sorted by id, each with the frame
-- whose context it runs in one step up (its parent for DELEGATECALL and CALLCODE, itself otherwise), and its
-- precompile calls collapsed per calling frame and precompile.
trees AS (
    SELECT
        block_number,
        transaction_hash,
        any(transaction_index) AS transaction_index,
        arraySort(groupArrayIf(
            (call_frame_id, if(call_type IN ('DELEGATECALL', 'CALLCODE'), parent_id, call_frame_id), depth, target),
            NOT is_precompile_call
        )) AS tree,
        sumMapIf(
            [(parent_id, target)],
            [toUInt64(1)],
            [gas],
            [toUInt64(ifNull(NOT precompile_success, false))],
            [toUInt64(precompile_success IS NULL OR precompile_input_size IS NULL OR (target = modexp AND NOT has_input))],
            [toUInt64(ifNull(precompile_input_size, 0))],
            is_precompile_call
        ) AS sums,
        minMapIf([(parent_id, target)], [call_frame_id], is_precompile_call) AS firsts
    FROM frames
    WHERE (block_number, transaction_hash) GLOBAL IN (
        SELECT block_number, transaction_hash FROM frames WHERE is_precompile_call
    )
    GROUP BY block_number, transaction_hash
),
-- The distinct moduli of each transaction's modexp calls per calling frame, kept apart from trees so they are not
-- copied onto every calling frame's row.
call_moduli AS (
    SELECT
        block_number,
        transaction_hash,
        (parent_id, target) AS key,
        groupUniqArray(assumeNotNull(modulus)) AS key_moduli
    FROM frames
    WHERE target = modexp AND has_input AND modulus IS NOT NULL
    GROUP BY block_number, transaction_hash, key
),
resolved AS (
    SELECT
        block_number,
        transaction_hash,
        transaction_index,
        ids,
        ups,
        targets,
        key,
        key.2 AS precompile_address,
        n AS call_count,
        g AS gas,
        failed AS failed_count,
        unrecorded AS unrecorded_count,
        input_size AS input_size_sum,
        first_id AS first_call_frame_id,
        indexOfAssumeSorted(ids, key.1) AS calling_index,
        targets[calling_index] AS code_address,
        -- ClickHouse copies every array a lambda captures once per element, so the walk captures only the two
        -- numeric arrays and looks the address up afterwards. A frame has at most depth ancestors, so depth + 1
        -- steps reach the context.
        targets[indexOfAssumeSorted(ids, arrayFold(
            (id, step) -> ups[indexOfAssumeSorted(ids, id)],
            range(depths[calling_index] + 1),
            key.1
        ))] AS caller_address
    FROM (
        SELECT
            block_number,
            transaction_hash,
            transaction_index,
            tree.1 AS ids,
            tree.2 AS ups,
            tree.3 AS depths,
            arrayMap((id, target) -> if(id = 0 AND target = '', created_address, target), tree.1, tree.4) AS targets,
            sums,
            firsts
        FROM trees
        GLOBAL LEFT JOIN created USING (block_number, transaction_hash)
    )
    ARRAY JOIN sums.1 AS key, sums.2 AS n, sums.3 AS g, sums.4 AS failed, sums.5 AS unrecorded, sums.6 AS input_size,
        firsts.2 AS first_id
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    block_number,
    precompile_address,
    caller_address,
    code_address,
    toUInt32(sum(call_count)) AS call_count,
    toUInt32(uniqExact(transaction_hash)) AS transaction_count,
    argMin(transaction_hash, (transaction_index, first_call_frame_id)) AS first_transaction_hash,
    sum(gas) AS gas,
    if(sum(unrecorded_count) > 0, NULL, toUInt32(sum(failed_count))) AS failed_call_count,
    if(sum(unrecorded_count) > 0, NULL, sum(input_size_sum)) AS input_bytes,
    arraySort(groupUniqArrayArray(key_moduli)) AS modexp_moduli
FROM resolved
GLOBAL LEFT JOIN call_moduli USING (block_number, transaction_hash, key)
GROUP BY block_number, precompile_address, caller_address, code_address
