---
table: int_verifier_precompile_call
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
-- One row per call into a verifier: a contract that itself calls BN254 addition, multiplication or pairing
-- (0x06 to 0x08), KZG point evaluation (0x0a) or an EIP-2537 precompile (0x0b to 0x11), with every precompile
-- it calls, its caller and the call path above it. canonical_execution_traces has no frame for a call into a
-- precompile, but the structlog frames behind int_transaction_call_frame do.
--
-- Contracts are execution contexts, as in int_block_precompile_call: walking up from a frame, the first frame
-- not entered by DELEGATECALL or CALLCODE. So a verifier behind a proxy is the proxy, and the code that made its
-- first precompile call (usually the implementation) is verifier_code_address. A verifier that calls itself again
-- is one call: consecutive contexts with the same address merge into the outermost. A verifier that calls another
-- verifier gives two rows, and the outer row's gas includes the inner call.
--
-- A contract-creation transaction's root frame can lack a target in int_transaction_call_frame, so it is taken
-- from the creation's trace, as int_block_precompile_call does. 0x0b to 0x11 are precompiles only from
-- PRAGUE_BLOCK_NUMBER and 0x100 only from OSAKA_BLOCK_NUMBER: earlier calls to them reached empty accounts.
--
-- Frames carry no precompile outcome, so failed calls count. Blocks missing from int_transaction_call_frame read
-- as no calls. On mainnet, structlog frames hold precompile calls only from block 23,272,871, as for
-- int_block_precompile_call, so blocks before it are not written and must be read as missing, not as zero.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    [
        '0x0000000000000000000000000000000000000001', '0x0000000000000000000000000000000000000002',
        '0x0000000000000000000000000000000000000003', '0x0000000000000000000000000000000000000004',
        '0x0000000000000000000000000000000000000005', '0x0000000000000000000000000000000000000006',
        '0x0000000000000000000000000000000000000007', '0x0000000000000000000000000000000000000008',
        '0x0000000000000000000000000000000000000009', '0x000000000000000000000000000000000000000a'
    ] AS early_precompiles,
    [
        '0x000000000000000000000000000000000000000b', '0x000000000000000000000000000000000000000c',
        '0x000000000000000000000000000000000000000d', '0x000000000000000000000000000000000000000e',
        '0x000000000000000000000000000000000000000f', '0x0000000000000000000000000000000000000010',
        '0x0000000000000000000000000000000000000011'
    ] AS eip2537_precompiles,
    [
        '0x0000000000000000000000000000000000000006', '0x0000000000000000000000000000000000000007',
        '0x0000000000000000000000000000000000000008', '0x000000000000000000000000000000000000000a',
        '0x000000000000000000000000000000000000000b', '0x000000000000000000000000000000000000000c',
        '0x000000000000000000000000000000000000000d', '0x000000000000000000000000000000000000000e',
        '0x000000000000000000000000000000000000000f', '0x0000000000000000000000000000000000000010',
        '0x0000000000000000000000000000000000000011'
    ] AS verifier_precompiles,
    '0x0000000000000000000000000000000000000100' AS p256_verify,
    {{ default "0" .env.PRAGUE_BLOCK_NUMBER }} AS prague_block,
    {{ default "0" .env.OSAKA_BLOCK_NUMBER }} AS osaka_block,
    if('{{ .env.NETWORK }}' = 'mainnet', 23272871, 0) AS first_covered_block,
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
        gas_cumulative,
        depth > 0 AND (
            has(early_precompiles, target)
            OR (has(eip2537_precompiles, target) AND block_number >= prague_block)
            OR (target = p256_verify AND block_number >= osaka_block)
        ) AS is_precompile_call
    FROM {{ index .dep "{{transformation}}" "int_transaction_call_frame" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN greatest({{ .bounds.start }}, first_covered_block) AND {{ .bounds.end }}
),
verifier_transactions AS (
    SELECT DISTINCT block_number, transaction_hash
    FROM frames
    WHERE is_precompile_call AND has(verifier_precompiles, target)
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
            SELECT block_number, transaction_hash
            FROM frames
            WHERE call_frame_id = 0
                AND target = ''
                AND (block_number, transaction_hash) GLOBAL IN (SELECT block_number, transaction_hash FROM verifier_transactions)
        )
    GROUP BY block_number, transaction_hash
),
-- One row per transaction that called a verifier precompile: its frames that run code, sorted by id, and its
-- precompile calls collapsed per calling frame and precompile.
trees AS (
    SELECT
        block_number,
        transaction_hash,
        any(transaction_index) AS transaction_index,
        arraySort(groupArrayIf(
            (call_frame_id, parent_id, call_type NOT IN ('DELEGATECALL', 'CALLCODE'), depth, target, gas_cumulative),
            NOT is_precompile_call
        )) AS tree,
        sumMapIf([(parent_id, target)], [toUInt64(1)], [gas], is_precompile_call) AS sums,
        minMapIf([(parent_id, target)], [call_frame_id], is_precompile_call) AS firsts
    FROM frames
    WHERE (block_number, transaction_hash) GLOBAL IN (SELECT block_number, transaction_hash FROM verifier_transactions)
    GROUP BY block_number, transaction_hash
),
-- One row per calling frame and precompile, with the execution contexts from the calling frame up to the root.
calls AS (
    SELECT
        block_number,
        transaction_hash,
        transaction_index,
        key.2 AS precompile_address,
        n AS call_count,
        g AS precompile_gas,
        first_id AS first_call_frame_id,
        targets[chain[1]] AS code_address,
        -- ClickHouse copies every array a lambda captures once per element, so no lambda here captures the address
        -- array of every frame. A frame has depth ancestors, so depth steps reach the root.
        arrayFold(
            (acc, step) -> if(ids[acc[-1]] = 0, acc, arrayPushBack(acc, indexOfAssumeSorted(ids, parents[acc[-1]]))),
            range(depths[indexOfAssumeSorted(ids, key.1)]),
            [indexOfAssumeSorted(ids, key.1)]
        ) AS chain,
        arrayFilter(i -> is_context[i], chain) AS context_indexes,
        -- Ancestors have smaller ids than their descendants, so reversing the frames in id order puts the
        -- nearest context first.
        arrayReverse(arrayFilter((t, i) -> has(context_indexes, i), targets, arrayEnumerate(targets))) AS context_addresses,
        arrayFirstIndex(a -> a != context_addresses[1], context_addresses) AS first_other_context,
        if(first_other_context = 0, length(context_addresses), toUInt64(first_other_context - 1)) AS verifier_contexts,
        context_indexes[verifier_contexts] AS verifier_index,
        ids[verifier_index] AS verifier_call_frame_id,
        context_addresses[1] AS verifier_address,
        gas_cumulatives[verifier_index] AS verifier_gas,
        arraySlice(context_addresses, verifier_contexts + 1) AS above,
        arrayFilter((a, i) -> i = 1 OR a != above[i - 1], above, arrayEnumerate(above)) AS caller_addresses
    FROM (
        SELECT
            block_number,
            transaction_hash,
            transaction_index,
            tree.1 AS ids,
            tree.2 AS parents,
            tree.3 AS is_context,
            tree.4 AS depths,
            arrayMap((id, target) -> if(id = 0 AND target = '', created_address, target), tree.1, tree.5) AS targets,
            tree.6 AS gas_cumulatives,
            sums,
            firsts
        FROM trees
        GLOBAL LEFT JOIN created USING (block_number, transaction_hash)
    )
    ARRAY JOIN sums.1 AS key, sums.2 AS n, sums.3 AS g, firsts.2 AS first_id
    -- A call whose walk does not reach the root frame sits below a frame missing from int_transaction_call_frame,
    -- so its contexts are unknown.
    WHERE chain[-1] = 1 AND ids[1] = 0
),
verifier_calls AS (
    SELECT
        block_number,
        transaction_hash,
        any(transaction_index) AS transaction_index,
        verifier_call_frame_id AS call_frame_id,
        any(verifier_address) AS verifier_address,
        argMin(code_address, first_call_frame_id) AS verifier_code_address,
        any(caller_addresses) AS caller_addresses,
        sumMap([precompile_address], [call_count], [precompile_gas]) AS precompiles,
        any(verifier_gas) AS gas
    FROM calls
    GROUP BY block_number, transaction_hash, verifier_call_frame_id
    HAVING hasAny(precompiles.1, verifier_precompiles)
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    block_number,
    transaction_hash,
    transaction_index,
    call_frame_id,
    verifier_address,
    verifier_code_address,
    caller_addresses[1] AS caller_address,
    caller_addresses,
    precompiles.1 AS precompile_addresses,
    arrayMap(n -> toUInt32(n), precompiles.2) AS precompile_call_counts,
    precompiles.3 AS precompile_gas,
    gas
FROM verifier_calls
