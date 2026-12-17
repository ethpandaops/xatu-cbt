---
table: int_arbitrum_delayed_message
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
  - "{{transformation}}.dim_bridge_contract"
---
-- One row per message queued in the delayed inbox of an Arbitrum bridge in
-- dim_bridge_contract, decoded from three events in the same transaction:
--   Bridge  MessageDelivered(uint256 indexed messageIndex, bytes32 indexed beforeInboxAcc, address inbox, uint8 kind, address sender, bytes32 messageDataHash, uint256 baseFeeL1, uint64 timestamp)
--   Inbox   InboxMessageDelivered(uint256 indexed messageNum, bytes data), emitted by the contract named as inbox
--   Gateway DepositInitiated(address l1Token, address indexed from, address indexed to, uint256 indexed sequenceNumber, uint256 amount)
-- The Inbox records the L1 caller aliased for L2 (plus 0x1111000000000000000000000000000000001111),
-- so l1_sender undoes the alias for messages from a registered inbox. The
-- SequencerInbox records its batch poster unaliased.
-- A DepositInitiated counts as the gateway deposit of a message when its
-- sequence number is the message index and its emitter is the message's L1
-- sender, so another chain's gateway never matches. Any contract can send a
-- message and emit that event, so gateway_registered says whether
-- dim_bridge_contract lists the emitter as a token gateway of the chain.
-- deposit_type names the value a message moves into the chain: a token deposit
-- only through a registered gateway, otherwise the ETH it carries. A
-- DepositInitiated from an unregistered contract proves nothing about custody,
-- so its message is typed by its ETH and keeps the claim in the gateway columns.
-- WETH gateway deposits name WETH while the bridge receives ETH, in eth_value.
-- Message data layouts by kind, after the ABI offset and length words:
--   9 submit_retryable: to, l2CallValue, deposit, maxSubmissionCost, excessFeeRefundAddress, callValueRefundAddress, gasLimit, maxFeePerGas, dataLength, data
--   12 eth_deposit: abi.encodePacked(address to, uint256 value)
--   7 l2_funded_by_l1: a type byte, then for type 0 gasLimit, maxFeePerGas, nonce, to, value, and for type 1 gasLimit, maxFeePerGas, to, value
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
    WHERE protocol = 'arbitrum'
        AND role IN ('bridge', 'inbox', 'sequencer_inbox', 'rollup_event_inbox', 'erc20_gateway', 'custom_gateway', 'weth_gateway', 'token_gateway')
        AND (
            SELECT throwIf(count() = 0 AND '{{ .env.NETWORK }}' = 'mainnet', 'dim_bridge_contract has no Arbitrum rows yet')
            FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
            WHERE protocol = 'arbitrum'
        ) = 0
),
messages AS (
    SELECT
        c.chain AS chain,
        toUInt32(l.block_number) AS block_number,
        toUInt32(l.transaction_index) AS transaction_index,
        l.transaction_hash AS transaction_hash,
        l.log_index AS log_index,
        l.address AS bridge,
        reinterpretAsUInt64(reverse(unhex(substring(assumeNotNull(l.topic1), 51, 16)))) AS message_index,
        CAST(lower(assumeNotNull(l.topic2)) AS FixedString(66)) AS before_inbox_acc,
        concat('0x', substring(l.data, 3 + 24, 40)) AS inbox,
        reinterpretAsUInt8(unhex(substring(l.data, 3 + 64 + 62, 2))) AS kind,
        concat('0x', substring(l.data, 3 + 64 * 2 + 24, 40)) AS sender,
        CAST(concat('0x', substring(l.data, 3 + 64 * 3, 64)) AS FixedString(66)) AS message_data_hash,
        reinterpretAsUInt256(reverse(unhex(substring(l.data, 3 + 64 * 4, 64)))) AS base_fee_l1,
        toDateTime(reinterpretAsUInt64(reverse(unhex(substring(l.data, 3 + 64 * 5 + 48, 16))))) AS block_date_time
    FROM (
        SELECT block_number, transaction_index, transaction_hash, log_index, address, topic1, topic2, assumeNotNull(data) AS data
        FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND topic0 = '0x5e3c1311ea442664e8b1611bfabef659120ea7a0a2cfc0667700bebc69cbffe1'
            AND address GLOBAL IN (SELECT address FROM contracts WHERE role = 'bridge')
            AND topic1 IS NOT NULL
            AND topic2 IS NOT NULL
            AND length(data) = 2 + 64 * 6
    ) AS l
    GLOBAL INNER JOIN contracts AS c ON l.address = c.address
    WHERE c.role = 'bridge' AND l.block_number BETWEEN c.start_block AND c.end_block
),
payloads AS (
    SELECT
        transaction_hash,
        address AS inbox,
        reinterpretAsUInt64(reverse(unhex(substring(assumeNotNull(topic1), 51, 16)))) AS message_index,
        toUInt32(reinterpretAsUInt64(reverse(unhex(substring(assumeNotNull(data), 3 + 64 + 48, 16))))) AS data_length,
        substring(assumeNotNull(data), 3 + 64 * 2, 2 * data_length) AS payload
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND topic0 = '0xff64905f73a67fb594e0f940a8075a860db489ad991e032f48c81123eb52d60b'
        AND transaction_hash GLOBAL IN (SELECT transaction_hash FROM messages)
        AND topic1 IS NOT NULL
        AND length(data) >= 2 + 64 * 2
),
gateway_deposits AS (
    SELECT
        transaction_hash,
        address AS gateway,
        reinterpretAsUInt64(reverse(unhex(substring(assumeNotNull(topic3), 51, 16)))) AS message_index,
        concat('0x', substring(assumeNotNull(data), 3 + 24, 40)) AS token_address,
        reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(data), 3 + 64, 64)))) AS token_amount,
        concat('0x', substring(assumeNotNull(topic1), 27, 40)) AS token_from,
        concat('0x', substring(assumeNotNull(topic2), 27, 40)) AS token_to
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND topic0 = '0xb8910b9960c443aac3240b98585384e3a6f109fbf6969e264c3f183d69aba7e1'
        AND transaction_hash GLOBAL IN (SELECT transaction_hash FROM messages)
        AND topic1 IS NOT NULL
        AND topic2 IS NOT NULL
        AND topic3 IS NOT NULL
        AND length(data) = 2 + 64 * 2
),
decoded AS (
    SELECT
        m.*,
        multiIf(
            m.kind = 3, 'l2_message',
            m.kind = 7, 'l2_funded_by_l1',
            m.kind = 8, 'rollup_event',
            m.kind = 9, 'submit_retryable',
            m.kind = 11, 'initialize',
            m.kind = 12, 'eth_deposit',
            m.kind = 13, 'batch_posting_report',
            'unknown'
        ) AS kind_name,
        (m.chain, m.inbox) GLOBAL IN (
            SELECT chain, address FROM contracts WHERE role IN ('inbox', 'sequencer_inbox', 'rollup_event_inbox')
        ) AS inbox_registered,
        if(
            (m.chain, m.inbox) GLOBAL IN (SELECT chain, address FROM contracts WHERE role = 'inbox'),
            lower(concat('0x', leftPad(hex(
                (reinterpretAsUInt256(reverse(unhex(substring(m.sender, 3)))) + bitShiftLeft(toUInt256(1), 160)
                    - reinterpretAsUInt256(reverse(unhex('1111000000000000000000000000000000001111'))))
                % bitShiftLeft(toUInt256(1), 160)
            ), 40, '0'))),
            m.sender
        ) AS l1_sender,
        p.data_length AS data_length,
        ifNull(p.payload, '') AS payload,
        if(p.payload IS NULL, NULL, lower(hex(keccak256(unhex(payload)))) = substring(m.message_data_hash, 3)) AS data_hash_matches,
        m.kind = 9 AND length(payload) >= 64 * 9 AS is_retryable,
        m.kind = 12 AND length(payload) = 104 AS is_eth_deposit,
        m.kind = 7 AND substring(payload, 1, 2) = '00' AND length(payload) >= 2 * 161 AS is_funded_eoa,
        m.kind = 7 AND substring(payload, 1, 2) = '01' AND length(payload) >= 2 * 129 AS is_funded_contract
    FROM messages AS m
    GLOBAL LEFT JOIN payloads AS p
        ON p.transaction_hash = m.transaction_hash AND p.inbox = m.inbox AND p.message_index = m.message_index
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    d.chain AS chain,
    d.message_index AS message_index,
    d.block_number AS block_number,
    d.block_date_time AS block_date_time,
    d.transaction_index AS transaction_index,
    d.transaction_hash AS transaction_hash,
    d.log_index AS log_index,
    d.bridge AS bridge,
    d.inbox AS inbox,
    d.inbox_registered AS inbox_registered,
    d.kind AS kind,
    d.kind_name AS kind_name,
    d.sender AS sender,
    d.l1_sender AS l1_sender,
    d.message_data_hash AS message_data_hash,
    d.before_inbox_acc AS before_inbox_acc,
    d.base_fee_l1 AS base_fee_l1,
    d.data_length AS data_length,
    d.data_hash_matches AS data_hash_matches,
    multiIf(
        ifNull(gateway_registered, false), 'token',
        l2_to IS NULL OR eth_value = 0, 'none',
        d.kind_name = 'eth_deposit', 'eth',
        d.kind_name = 'submit_retryable', 'retryable',
        d.kind_name = 'l2_funded_by_l1', 'l2_transaction',
        'none'
    ) AS deposit_type,
    multiIf(
        d.is_eth_deposit, reinterpretAsUInt256(reverse(unhex(substring(d.payload, 41, 64)))),
        d.is_retryable, reinterpretAsUInt256(reverse(unhex(substring(d.payload, 1 + 64 * 2, 64)))),
        d.is_funded_eoa, reinterpretAsUInt256(reverse(unhex(substring(d.payload, 1 + 2 * 129, 64)))),
        d.is_funded_contract, reinterpretAsUInt256(reverse(unhex(substring(d.payload, 1 + 2 * 97, 64)))),
        toUInt256(0)
    ) AS eth_value,
    multiIf(
        d.is_eth_deposit, concat('0x', substring(d.payload, 1, 40)),
        d.is_retryable, concat('0x', substring(d.payload, 1 + 24, 40)),
        d.is_funded_eoa, concat('0x', substring(d.payload, 1 + 2 * 97 + 24, 40)),
        d.is_funded_contract, concat('0x', substring(d.payload, 1 + 2 * 65 + 24, 40)),
        NULL
    ) AS l2_to,
    if(d.is_retryable, reinterpretAsUInt256(reverse(unhex(substring(d.payload, 1 + 64, 64)))), NULL) AS l2_call_value,
    if(d.is_retryable, reinterpretAsUInt256(reverse(unhex(substring(d.payload, 1 + 64 * 3, 64)))), NULL) AS max_submission_cost,
    if(d.is_retryable, concat('0x', substring(d.payload, 1 + 64 * 4 + 24, 40)), NULL) AS excess_fee_refund_address,
    if(d.is_retryable, concat('0x', substring(d.payload, 1 + 64 * 5 + 24, 40)), NULL) AS call_value_refund_address,
    if(d.is_retryable, reinterpretAsUInt256(reverse(unhex(substring(d.payload, 1 + 64 * 6, 64)))), NULL) AS gas_limit,
    if(d.is_retryable, reinterpretAsUInt256(reverse(unhex(substring(d.payload, 1 + 64 * 7, 64)))), NULL) AS max_fee_per_gas,
    g.gateway AS gateway,
    if(
        g.gateway IS NULL,
        NULL,
        (d.chain, g.gateway) GLOBAL IN (
            SELECT chain, address FROM contracts WHERE role IN ('erc20_gateway', 'custom_gateway', 'weth_gateway', 'token_gateway')
        )
    ) AS gateway_registered,
    g.token_address AS token_address,
    g.token_amount AS token_amount,
    g.token_from AS token_from,
    g.token_to AS token_to
FROM decoded AS d
GLOBAL LEFT JOIN gateway_deposits AS g
    ON g.transaction_hash = d.transaction_hash AND g.message_index = d.message_index AND g.gateway = d.l1_sender
SETTINGS join_use_nulls = 1
