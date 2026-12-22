---
table: fct_arbitrum_withdrawal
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
  - "{{external}}.canonical_execution_traces"
  - "{{external}}.canonical_execution_block"
  - "{{transformation}}.dim_bridge_contract"
---
-- One row per call an Arbitrum bridge in dim_bridge_contract made for an outbox,
-- which is how every L2 to L1 withdrawal pays out:
--   Bridge  BridgeCallTriggered(address indexed outbox, address indexed to, uint256 value, bytes data)
--   Outbox  OutBoxTransactionExecuted(address indexed to, address indexed l2Sender, uint256 indexed outboxEntryIndex, uint256 transactionIndex)
--   Gateway WithdrawalFinalized(address l1Token, address indexed from, address indexed to, uint256 indexed exitNum, uint256 amount)
-- The Outbox emits its event, then calls the bridge, which emits after the call
-- returns, so a gateway's WithdrawalFinalized falls between the two. An
-- execution can run inside another one's call, so the events nest like
-- brackets: a bridge call pairs with the nearest earlier execution and
-- WithdrawalFinalized at the same nesting depth in its transaction, counting
-- only executions by outboxes the transaction's bridge calls name. The outbox comes from the event, so calls
-- for outboxes missing from the registry still show, with outbox_registered false.
-- Any call target can emit WithdrawalFinalized, so a withdrawal is only typed
-- token when dim_bridge_contract lists the emitter as a token gateway of the
-- chain. Otherwise it is typed by its ETH and keeps the claim in the gateway columns.
-- Nitro outboxes log entry index 0 and the message's position in the send
-- tree. Classic outboxes log the entry (batch) number and the position in it.
-- The L2 block and timestamp come from the executeTransaction call in traces:
--   Nitro   executeTransaction(bytes32[] proof, uint256 index, address l2Sender, address to, uint256 l2Block, uint256 l1Block, uint256 l2Timestamp, uint256 value, bytes data)
--   Classic executeTransaction(uint256 outboxIndex, bytes32[] proof, uint256 index, address l2Sender, address destAddr, uint256 l2Block, uint256 l1Block, uint256 l2Timestamp, uint256 amount, bytes calldataForL1)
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
    WHERE protocol = 'arbitrum' AND role IN ('bridge', 'outbox', 'erc20_gateway', 'custom_gateway', 'weth_gateway', 'token_gateway')
        AND (
            SELECT throwIf(count() = 0 AND '{{ .env.NETWORK }}' = 'mainnet', 'dim_bridge_contract has no Arbitrum rows yet')
            FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
            WHERE protocol = 'arbitrum'
        ) = 0
),
calls AS (
    SELECT
        c.chain AS chain,
        toUInt32(l.block_number) AS block_number,
        l.transaction_hash AS transaction_hash,
        l.log_index AS log_index,
        l.address AS bridge,
        concat('0x', substring(l.topic1, 27, 40)) AS outbox,
        concat('0x', substring(l.topic2, 27, 40)) AS call_to,
        reinterpretAsUInt256(reverse(unhex(substring(l.data, 3, 64)))) AS eth_value,
        toUInt32(reinterpretAsUInt64(reverse(unhex(substring(l.data, 3 + 64 * 2 + 48, 16))))) AS call_data_length
    FROM (
        SELECT block_number, transaction_hash, log_index, address, lower(assumeNotNull(topic1)) AS topic1, lower(assumeNotNull(topic2)) AS topic2, assumeNotNull(data) AS data
        FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND topic0 = '0x2d9d115ef3e4a606d698913b1eae831a3cdfe20d9a83d48007b0526749c3d466'
            AND address GLOBAL IN (SELECT address FROM contracts WHERE role = 'bridge')
            AND topic1 IS NOT NULL
            AND topic2 IS NOT NULL
            AND length(data) >= 2 + 64 * 3
    ) AS l
    GLOBAL INNER JOIN contracts AS c ON l.address = c.address
    WHERE c.role = 'bridge' AND l.block_number BETWEEN c.start_block AND c.end_block
),
executions AS (
    SELECT
        transaction_hash,
        log_index,
        address AS outbox,
        concat('0x', substring(lower(assumeNotNull(topic1)), 27, 40)) AS call_to,
        concat('0x', substring(lower(assumeNotNull(topic2)), 27, 40)) AS l2_sender,
        reinterpretAsUInt64(reverse(unhex(substring(assumeNotNull(topic3), 51, 16)))) AS outbox_entry_index,
        reinterpretAsUInt64(reverse(unhex(substring(assumeNotNull(data), 3 + 48, 16)))) AS outbox_transaction_index
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND topic0 = '0x20af7f3bbfe38132b8900ae295cd9c8d1914be7052d061a511f3f728dab18964'
        AND (transaction_hash, address) GLOBAL IN (SELECT transaction_hash, outbox FROM calls)
        AND topic1 IS NOT NULL
        AND topic2 IS NOT NULL
        AND topic3 IS NOT NULL
        AND length(data) = 2 + 64
),
finalizations AS (
    SELECT
        transaction_hash,
        log_index,
        address AS gateway,
        concat('0x', substring(assumeNotNull(data), 3 + 24, 40)) AS token_address,
        reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(data), 3 + 64, 64)))) AS token_amount,
        concat('0x', substring(lower(assumeNotNull(topic1)), 27, 40)) AS token_from,
        concat('0x', substring(lower(assumeNotNull(topic2)), 27, 40)) AS token_to,
        reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(topic3), 3, 64)))) AS exit_num
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND topic0 = '0x891afe029c75c4f8c5855fc3480598bc5a53739344f6ae575bdb7ea2a79f56b3'
        AND transaction_hash GLOBAL IN (SELECT transaction_hash FROM calls)
        AND topic1 IS NOT NULL
        AND topic2 IS NOT NULL
        AND topic3 IS NOT NULL
        AND length(data) = 2 + 64 * 2
),
outbox_calls AS (
    SELECT
        transaction_hash,
        action_to AS outbox,
        startsWith(action_input, '0x08635a95') AS nitro,
        if(nitro, toUInt64(0), reinterpretAsUInt64(reverse(unhex(substring(action_input, 11 + 48, 16))))) AS outbox_entry_index,
        reinterpretAsUInt64(reverse(unhex(substring(action_input, 11 + 64 * if(nitro, 1, 2) + 48, 16)))) AS outbox_transaction_index,
        reinterpretAsUInt64(reverse(unhex(substring(action_input, 11 + 64 * if(nitro, 4, 5) + 48, 16)))) AS l2_block_number,
        toDateTime(reinterpretAsUInt64(reverse(unhex(substring(action_input, 11 + 64 * if(nitro, 6, 7) + 48, 16))))) AS l2_date_time
    FROM (
        SELECT transaction_hash, assumeNotNull(action_to) AS action_to, assumeNotNull(action_input) AS action_input
        FROM {{ index .dep "{{external}}" "canonical_execution_traces" "helpers" "from" }}
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND (transaction_hash, action_to) GLOBAL IN (SELECT transaction_hash, outbox FROM calls)
            AND (startsWith(action_input, '0x08635a95') OR startsWith(action_input, '0x9c5cfe0b'))
            AND length(action_input) >= 10 + 64 * 10
            AND error IS NULL
    )
    LIMIT 1 BY transaction_hash, outbox, outbox_entry_index, outbox_transaction_index
),
registered_calls AS (
    SELECT DISTINCT c.chain AS chain, c.outbox AS outbox, c.block_number AS block_number
    FROM calls AS c
    GLOBAL INNER JOIN contracts AS o ON o.chain = c.chain AND o.address = c.outbox
    WHERE o.role = 'outbox' AND c.block_number BETWEEN o.start_block AND o.end_block
),
blocks AS (
    SELECT block_number, block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND block_number GLOBAL IN (SELECT block_number FROM calls)
),
depths AS (
    SELECT
        transaction_hash,
        log_index,
        delta,
        toInt64(sum(delta) OVER (PARTITION BY transaction_hash ORDER BY log_index ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW))
            + if(delta < 0, 1, 0) AS depth
    FROM (
        SELECT transaction_hash, log_index, toInt8(1) AS delta FROM executions
        UNION ALL
        SELECT transaction_hash, log_index, toInt8(-1) AS delta FROM calls
        UNION ALL
        SELECT transaction_hash, log_index, toInt8(0) AS delta FROM finalizations
    )
),
paired AS (
    SELECT
        c.*,
        e.log_index AS outbox_log_index,
        e.l2_sender AS l2_sender,
        e.outbox_entry_index AS outbox_entry_index,
        e.outbox_transaction_index AS outbox_transaction_index
    FROM (
        SELECT c.*, d.depth AS depth
        FROM calls AS c
        GLOBAL INNER JOIN depths AS d ON d.transaction_hash = c.transaction_hash AND d.log_index = c.log_index
    ) AS c
    GLOBAL ASOF LEFT JOIN (
        SELECT e.*, d.depth AS depth
        FROM executions AS e
        GLOBAL INNER JOIN depths AS d ON d.transaction_hash = e.transaction_hash AND d.log_index = e.log_index
    ) AS e
        ON e.transaction_hash = c.transaction_hash AND e.depth = c.depth AND e.outbox = c.outbox AND c.log_index > e.log_index
),
with_tokens AS (
    SELECT
        p.*,
        if(f.log_index > ifNull(p.outbox_log_index, 0), f.gateway, NULL) AS gateway,
        if(f.log_index > ifNull(p.outbox_log_index, 0), f.token_address, NULL) AS token_address,
        if(f.log_index > ifNull(p.outbox_log_index, 0), f.token_amount, NULL) AS token_amount,
        if(f.log_index > ifNull(p.outbox_log_index, 0), f.token_from, NULL) AS token_from,
        if(f.log_index > ifNull(p.outbox_log_index, 0), f.token_to, NULL) AS token_to,
        if(f.log_index > ifNull(p.outbox_log_index, 0), f.exit_num, NULL) AS exit_num,
        if(
            gateway IS NULL,
            NULL,
            (p.chain, gateway) GLOBAL IN (
                SELECT chain, address FROM contracts WHERE role IN ('erc20_gateway', 'custom_gateway', 'weth_gateway', 'token_gateway')
            )
        ) AS gateway_registered
    FROM paired AS p
    GLOBAL ASOF LEFT JOIN (
        SELECT f.*, d.depth AS depth
        FROM finalizations AS f
        GLOBAL INNER JOIN depths AS d ON d.transaction_hash = f.transaction_hash AND d.log_index = f.log_index
    ) AS f
        ON f.transaction_hash = p.transaction_hash AND f.gateway = p.call_to AND f.depth = p.depth AND p.log_index > f.log_index
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    w.chain AS chain,
    w.block_number AS block_number,
    b.block_date_time AS block_date_time,
    w.transaction_hash AS transaction_hash,
    w.log_index AS log_index,
    if(w.is_token, w.token_address, NULL) AS token_address,
    if(w.is_token, assumeNotNull(w.token_amount), w.eth_value) AS amount,
    if(w.is_token, assumeNotNull(w.token_from), ifNull(w.l2_sender, '')) AS from_address,
    if(w.is_token, assumeNotNull(w.token_to), w.call_to) AS to_address,
    multiIf(w.is_token, 'token', w.eth_value > 0, 'eth', 'call') AS withdrawal_type,
    w.bridge AS bridge,
    w.outbox AS outbox,
    (w.chain, w.outbox, w.block_number) GLOBAL IN (SELECT chain, outbox, block_number FROM registered_calls) AS outbox_registered,
    w.call_to AS call_to,
    w.eth_value AS eth_value,
    w.call_data_length AS call_data_length,
    w.outbox_log_index AS outbox_log_index,
    w.l2_sender AS l2_sender,
    w.outbox_entry_index AS outbox_entry_index,
    w.outbox_transaction_index AS outbox_transaction_index,
    o.l2_block_number AS l2_block_number,
    o.l2_date_time AS l2_date_time,
    w.gateway AS gateway,
    w.gateway_registered AS gateway_registered,
    w.token_address AS gateway_token_address,
    w.token_amount AS gateway_token_amount,
    w.exit_num AS exit_num
FROM (SELECT *, ifNull(gateway_registered, false) AS is_token FROM with_tokens) AS w
GLOBAL INNER JOIN blocks AS b ON b.block_number = w.block_number
GLOBAL LEFT JOIN outbox_calls AS o
    ON o.transaction_hash = w.transaction_hash
    AND o.outbox = w.outbox
    AND o.outbox_entry_index = w.outbox_entry_index
    AND o.outbox_transaction_index = w.outbox_transaction_index
SETTINGS join_use_nulls = 1
