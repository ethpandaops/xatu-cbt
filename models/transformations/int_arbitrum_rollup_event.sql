---
table: int_arbitrum_rollup_event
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
  - arbitrum
dependencies:
  - "{{external}}.canonical_execution_logs"
  - "{{external}}.canonical_execution_block"
  - "{{transformation}}.dim_bridge_contract"
---
-- Assertion events of the Arbitrum rollups and send root updates of the
-- Outboxes in dim_bridge_contract. All static fields sit inline in the event data.
-- Rollups before BoLD:
--   NodeCreated(uint64 indexed nodeNum, bytes32 indexed parentNodeHash, bytes32 indexed nodeHash, bytes32 executionHash, Assertion assertion, bytes32 afterInboxBatchAcc, bytes32 wasmModuleRoot, uint256 inboxMaxCount)
--     15 words: the after state is words 6 to 10 (block hash, send root, batch, position, machine status)
--   NodeConfirmed(uint64 indexed nodeNum, bytes32 blockHash, bytes32 sendRoot)
--   NodeRejected(uint64 indexed nodeNum)
--   RollupChallengeStarted(uint64 indexed challengeIndex, address asserter, address challenger, uint64 challengedNode)
-- BoLD rollups:
--   AssertionCreated(bytes32 indexed assertionHash, bytes32 indexed parentAssertionHash, AssertionInputs assertion, bytes32 afterInboxBatchAcc, uint256 inboxMaxCount, bytes32 wasmModuleRoot, uint256 requiredStake, address challengeManager, uint64 confirmPeriodBlocks)
--     25 words: the after state is words 13 to 18 (block hash, send root, batch, position, machine status, end history root).
--     The config that governs the assertion is the one its parent recorded, in words 2 to 5
--     (wasm module root, required stake, challenge manager, confirm period blocks). The
--     top-level fields are the config recorded for the assertion's own children.
--   AssertionConfirmed(bytes32 indexed assertionHash, bytes32 blockHash, bytes32 sendRoot)
-- Outboxes:
--   SendRootUpdated(bytes32 indexed outputRoot, bytes32 indexed l2BlockHash)
-- dim_bridge_contract is scheduled, so CBT does not wait for it before running
-- this model. On mainnet, until its first run has written the Arbitrum rows, the
-- query fails and CBT retries the interval, instead of recording it done with
-- nothing in it. The registry lists mainnet contracts only, so other networks
-- run and write nothing.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
contracts AS (
    SELECT chain, role, address, start_block, ifNull(end_block, toUInt32(4294967295)) AS end_block
    FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
    WHERE protocol = 'arbitrum' AND role IN ('rollup', 'outbox')
        AND (
            SELECT throwIf(count() = 0 AND '{{ .env.NETWORK }}' = 'mainnet', 'dim_bridge_contract has no Arbitrum rows yet')
            FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
            WHERE protocol = 'arbitrum'
        ) = 0
),
logs AS (
    SELECT
        block_number,
        transaction_index,
        transaction_hash,
        log_index,
        address,
        multiIf(
            topic0 = '0x4f4caa9e67fb994e349dd35d1ad0ce23053d4323f83ce11dc817b5435031d096' AND length(data) = 2 + 64 * 15, 'node_created',
            topic0 = '0x22ef0479a7ff660660d1c2fe35f1b632cf31675c2d9378db8cec95b00d8ffa3c' AND length(data) = 2 + 64 * 2, 'node_confirmed',
            topic0 = '0xeaffa3d968707ec919a2fc9f31d5ab2b86c905881ff561725d5a82fc95ad4640', 'node_rejected',
            topic0 = '0x6db7dc2f507647d135035469b27aa79cea90582779d084a7821d6cd092cbd873' AND length(data) = 2 + 64 * 3, 'challenge_started',
            topic0 = '0x901c3aee23cf4478825462caaab375c606ab83516060388344f0650340753630' AND length(data) = 2 + 64 * 25, 'assertion_created',
            topic0 = '0xfc42829b29c259a7370ab56c8f69fce23b5f351a9ce151da453281993ec0090c' AND length(data) = 2 + 64 * 2, 'assertion_confirmed',
            topic0 = '0xb4df3847300f076a369cd76d2314b470a1194d9e8a6bb97f1860aee88a5f6748', 'send_root_updated',
            ''
        ) AS event_name,
        lower(assumeNotNull(topic1)) AS topic1,
        lower(ifNull(topic2, '')) AS topic2,
        lower(ifNull(topic3, '')) AS topic3,
        ifNull(data, '') AS data
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND topic0 IN (
            '0x4f4caa9e67fb994e349dd35d1ad0ce23053d4323f83ce11dc817b5435031d096',
            '0x22ef0479a7ff660660d1c2fe35f1b632cf31675c2d9378db8cec95b00d8ffa3c',
            '0xeaffa3d968707ec919a2fc9f31d5ab2b86c905881ff561725d5a82fc95ad4640',
            '0x6db7dc2f507647d135035469b27aa79cea90582779d084a7821d6cd092cbd873',
            '0x901c3aee23cf4478825462caaab375c606ab83516060388344f0650340753630',
            '0xfc42829b29c259a7370ab56c8f69fce23b5f351a9ce151da453281993ec0090c',
            '0xb4df3847300f076a369cd76d2314b470a1194d9e8a6bb97f1860aee88a5f6748'
        )
        AND address GLOBAL IN (SELECT address FROM contracts)
        AND topic1 IS NOT NULL
),
blocks AS (
    SELECT block_number, block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND block_number GLOBAL IN (SELECT block_number FROM logs)
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    c.chain AS chain,
    toUInt32(l.block_number) AS block_number,
    b.block_date_time AS block_date_time,
    toUInt32(l.transaction_index) AS transaction_index,
    l.transaction_hash AS transaction_hash,
    l.log_index AS log_index,
    l.address AS contract,
    l.event_name AS event_name,
    CAST(multiIf(
        l.event_name = 'node_created', l.topic3,
        l.event_name IN ('assertion_created', 'assertion_confirmed'), l.topic1,
        NULL
    ) AS Nullable(FixedString(66))) AS assertion_hash,
    CAST(if(l.event_name IN ('node_created', 'assertion_created'), l.topic2, NULL) AS Nullable(FixedString(66))) AS parent_assertion_hash,
    multiIf(
        l.event_name IN ('node_created', 'node_confirmed', 'node_rejected'), reinterpretAsUInt64(reverse(unhex(substring(l.topic1, 51, 16)))),
        l.event_name = 'challenge_started', reinterpretAsUInt64(reverse(unhex(substring(l.data, 3 + 64 * 2 + 48, 16)))),
        NULL
    ) AS node_num,
    CAST(multiIf(
        l.event_name = 'node_created', concat('0x', substring(l.data, 3 + 64 * 6, 64)),
        l.event_name = 'assertion_created', concat('0x', substring(l.data, 3 + 64 * 13, 64)),
        l.event_name IN ('node_confirmed', 'assertion_confirmed'), concat('0x', substring(l.data, 3, 64)),
        l.event_name = 'send_root_updated', l.topic2,
        NULL
    ) AS Nullable(FixedString(66))) AS l2_block_hash,
    CAST(multiIf(
        l.event_name = 'node_created', concat('0x', substring(l.data, 3 + 64 * 7, 64)),
        l.event_name = 'assertion_created', concat('0x', substring(l.data, 3 + 64 * 14, 64)),
        l.event_name IN ('node_confirmed', 'assertion_confirmed'), concat('0x', substring(l.data, 3 + 64, 64)),
        l.event_name = 'send_root_updated', l.topic1,
        NULL
    ) AS Nullable(FixedString(66))) AS send_root,
    multiIf(
        l.event_name = 'node_created', reinterpretAsUInt64(reverse(unhex(substring(l.data, 3 + 64 * 8 + 48, 16)))),
        l.event_name = 'assertion_created', reinterpretAsUInt64(reverse(unhex(substring(l.data, 3 + 64 * 15 + 48, 16)))),
        NULL
    ) AS inbox_batch,
    multiIf(
        l.event_name = 'node_created', reinterpretAsUInt64(reverse(unhex(substring(l.data, 3 + 64 * 9 + 48, 16)))),
        l.event_name = 'assertion_created', reinterpretAsUInt64(reverse(unhex(substring(l.data, 3 + 64 * 16 + 48, 16)))),
        NULL
    ) AS inbox_position,
    multiIf(
        l.event_name = 'node_created', reinterpretAsUInt8(unhex(substring(l.data, 3 + 64 * 10 + 62, 2))),
        l.event_name = 'assertion_created', reinterpretAsUInt8(unhex(substring(l.data, 3 + 64 * 17 + 62, 2))),
        NULL
    ) AS machine_status,
    multiIf(
        l.event_name = 'node_created', reinterpretAsUInt64(reverse(unhex(substring(l.data, 3 + 64 * 14 + 48, 16)))),
        l.event_name = 'assertion_created', reinterpretAsUInt64(reverse(unhex(substring(l.data, 3 + 64 * 20 + 48, 16)))),
        NULL
    ) AS inbox_max_count,
    CAST(multiIf(
        l.event_name = 'node_created', concat('0x', substring(l.data, 3 + 64 * 13, 64)),
        l.event_name = 'assertion_created', concat('0x', substring(l.data, 3 + 64 * 2, 64)),
        NULL
    ) AS Nullable(FixedString(66))) AS wasm_module_root,
    if(l.event_name = 'assertion_created', reinterpretAsUInt256(reverse(unhex(substring(l.data, 3 + 64 * 3, 64)))), NULL) AS required_stake,
    if(l.event_name = 'assertion_created', concat('0x', substring(l.data, 3 + 64 * 4 + 24, 40)), NULL) AS challenge_manager,
    if(l.event_name = 'assertion_created', reinterpretAsUInt64(reverse(unhex(substring(l.data, 3 + 64 * 5 + 48, 16)))), NULL) AS confirm_period_blocks,
    if(l.event_name = 'challenge_started', reinterpretAsUInt64(reverse(unhex(substring(l.topic1, 51, 16)))), NULL) AS challenge_index
FROM logs AS l
GLOBAL INNER JOIN contracts AS c ON l.address = c.address
GLOBAL INNER JOIN blocks AS b ON l.block_number = b.block_number
WHERE l.event_name != ''
    AND l.block_number BETWEEN c.start_block AND c.end_block
    AND (
        (c.role = 'rollup' AND l.event_name != 'send_root_updated')
        OR (c.role = 'outbox' AND l.event_name = 'send_root_updated')
    )
    AND (l.event_name NOT IN ('node_created', 'assertion_created', 'send_root_updated') OR l.topic2 != '')
    AND (l.event_name != 'node_created' OR l.topic3 != '')
