---
table: int_lighter_batch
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
  - "{{external}}.canonical_execution_logs"
  - "{{external}}.canonical_execution_storage_diffs"
  - "{{external}}.canonical_execution_block"
  - "{{transformation}}.dim_bridge_contract"
---
-- One row per batch event of the Lighter rollup contract:
--   commit         BatchCommit(uint64 batchNumber, uint32 batchSize, uint64 endBlockNumber)
--   verification   BatchVerification(uint64 batchNumber, uint32 batchSize, uint64 endBlockNumber)
--   execution      BatchesExecuted(uint64 batchNumber, uint64 endBlockNumber), every batch up to batchNumber
--   revert         BatchesRevert(uint64 newTotalBlocksCommitted), batches after batchNumber are dropped
--   state_root_update  StateRootUpdate(uint64 batchNumber, bytes32 oldStateRoot, bytes32 newStateRoot),
--                  a state root replaced outside the batch flow
-- endBlockNumber is the last Lighter block in the batch. int_lighter_proof_verification has the verifier
-- each verification used.
--
-- Execution rows also carry executedPriorityRequestCount after the transaction, which no event emits: it
-- is the third uint64 from the low end of the rollup's storage slot 8, and null when the transaction left
-- it unchanged. A priority request is still open while its serial id is at least the latest count, and
-- the oldest open one decides when desert mode can start.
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
events AS (
    SELECT
        block_number, transaction_index, transaction_hash, log_index, address,
        assumeNotNull(data) AS data,
        multiIf(
            topic0 = '0x181b25ea9d4d730f30d779f3d2099c03b26b653c889d33eef253d54baaacbd0d', 'commit',
            topic0 = '0x5c836e1ff20ea85c52b6e3d2ef0124d3304bf3b37cc8fb0e2c84ae7d44c0593e', 'verification',
            topic0 = '0x5d490d991d08230b7690c7511bb854b7b8a05fb7c87e2348e1909384cb325511', 'execution',
            topic0 = '0x6d80424573caa7280d1b1d9933dd38c7532f82305e148b3f3a9df551a4c53581', 'revert',
            'state_root_update'
        ) AS event_name
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND address GLOBAL IN (SELECT address FROM rollups)
        AND topic0 IN (
            '0x181b25ea9d4d730f30d779f3d2099c03b26b653c889d33eef253d54baaacbd0d',
            '0x5c836e1ff20ea85c52b6e3d2ef0124d3304bf3b37cc8fb0e2c84ae7d44c0593e',
            '0x5d490d991d08230b7690c7511bb854b7b8a05fb7c87e2348e1909384cb325511',
            '0x6d80424573caa7280d1b1d9933dd38c7532f82305e148b3f3a9df551a4c53581',
            '0x645e0b8f839353842bdac87abd27fc8bdda536e0731cdb7cc75e4f0740b575ac'
        )
        AND length(data) = 2 + 64 * multiIf(event_name IN ('commit', 'verification', 'state_root_update'), 3, event_name = 'execution', 2, 1)
),
queue_heads AS (
    SELECT block_number, transaction_hash,
        reinterpretAsUInt64(reverse(unhex(substring(argMax(to_value, internal_index), 35, 16)))) AS executed_priority_request_count
    FROM {{ index .dep "{{external}}" "canonical_execution_storage_diffs" "helpers" "from" }}
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND address GLOBAL IN (SELECT address FROM rollups)
        AND slot = '0x0000000000000000000000000000000000000000000000000000000000000008'
        AND (block_number, transaction_hash) GLOBAL IN (
            SELECT block_number, transaction_hash FROM events WHERE event_name = 'execution'
        )
    GROUP BY block_number, transaction_hash
),
blocks AS (
    SELECT block_number, block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND block_number GLOBAL IN (SELECT block_number FROM events)
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    'lighter' AS chain,
    toUInt32(e.block_number) AS block_number,
    b.block_date_time AS block_date_time,
    toUInt32(e.transaction_index) AS transaction_index,
    e.transaction_hash AS transaction_hash,
    e.log_index AS log_index,
    e.address AS rollup,
    e.event_name AS event_name,
    reinterpretAsUInt64(reverse(unhex(substring(e.data, 3, 64)))) AS batch_number,
    if(e.event_name IN ('commit', 'verification'), reinterpretAsUInt32(reverse(unhex(substring(e.data, 67, 64)))), NULL) AS batch_size,
    multiIf(
        e.event_name IN ('commit', 'verification'), reinterpretAsUInt64(reverse(unhex(substring(e.data, 131, 64)))),
        e.event_name = 'execution', reinterpretAsUInt64(reverse(unhex(substring(e.data, 67, 64)))),
        NULL
    ) AS end_block_number,
    if(e.event_name = 'state_root_update', CAST(concat('0x', substring(e.data, 67, 64)) AS Nullable(FixedString(66))), NULL) AS old_state_root,
    if(e.event_name = 'state_root_update', CAST(concat('0x', substring(e.data, 131, 64)) AS Nullable(FixedString(66))), NULL) AS new_state_root,
    if(e.event_name = 'execution', q.executed_priority_request_count, NULL) AS executed_priority_request_count
FROM events AS e
GLOBAL INNER JOIN blocks AS b ON e.block_number = b.block_number
GLOBAL LEFT JOIN queue_heads AS q
    ON q.block_number = e.block_number
    AND q.transaction_hash = e.transaction_hash
SETTINGS join_use_nulls = 1
