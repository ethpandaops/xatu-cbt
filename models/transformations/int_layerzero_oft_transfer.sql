---
table: int_layerzero_oft_transfer
type: incremental
interval:
  type: block
  max: 50000
fill:
  direction: "tail"
  allow_gap_skipping: false
limits:
  min: 19093715
schedules:
  forwardfill: "@every 1m"
tags:
  - execution
  - bridge
  - layerzero
dependencies:
  - "{{external}}.canonical_execution_logs"
  - "{{external}}.canonical_execution_erc20_transfers"
  - "{{external}}.canonical_execution_block"
  - "{{transformation}}.dim_bridge_contract"
---
-- Tokens bridged through LayerZero OFT contracts on Ethereum, one row per
--   OFTSent(bytes32 indexed guid, uint32 dstEid, address indexed fromAddress, uint256 amountSentLD, uint256 amountReceivedLD)
--   OFTReceived(bytes32 indexed guid, uint32 srcEid, address indexed toAddress, uint256 amountReceivedLD)
-- from a contract the EndpointV2 in dim_bridge_contract sent or delivered the
-- packet for in the same transaction: a PacketSent from the OFT with the same
-- guid, or a PacketDelivered to the OFT whose guid, computed as the endpoint
-- does with 30101 as Ethereum's endpoint ID, matches. Any contract can emit
-- these events, so events from other contracts are left out.
--
-- The Stargate pools in dim_bridge_contract are the exception: they send
-- through the shared TokenMessaging app, and a bus ride (with a zero guid) or a
-- retried receive has no packet in its transaction, so every event they emit
-- is kept. oapp is the app the endpoint sent or delivered the packet for, and
-- null when there was none.
--
-- token and token_amount are the ERC-20 transfer that moved the tokens. For a
-- send it is a transfer into the OFT before the packet was sent, since the
-- endpoint can run the refund address's code after PacketSent and before
-- OFTSent. For a receive it is a transfer out of the OFT before OFTReceived. A
-- transfer of exactly the event's amount is preferred, then the closest one.
-- mechanism says what kind it was:
--   lock / release  a different token moved into or out of the OFT, as an
--                   OFTAdapter or a Stargate pool does with the token it holds
--   burn / mint     the OFT's own token moved to or from the zero address
--   none            no such transfer, such as for the native ETH pool
--
-- The model fills forward from LayerZero v2's start, so
-- int_layerzero_oft_adapter_transfer, which fills forward behind it, knows
-- every adapter that bridged before the blocks it processes.
-- dim_bridge_contract is scheduled, so it gives this model no bounds. Until its
-- first run has loaded the LayerZero contracts, this first statement fails the
-- interval, and CBT retries it instead of recording it with no rows.
SELECT throwIf(
    '{{ .env.NETWORK }}' = 'mainnet'
    AND (
        SELECT count()
        FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
        WHERE chain = 'layerzero'
    ) = 0,
    'dim_bridge_contract has no LayerZero contracts yet'
);

INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
contracts AS (
    SELECT DISTINCT address, role
    FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
    WHERE (protocol = 'layerzero_v2' AND role = 'endpoint')
        OR (protocol = 'stargate_v2' AND role = 'stargate_pool')
),
oft_events AS (
    SELECT
        block_number,
        transaction_index,
        transaction_hash,
        log_index,
        address AS oft,
        if(topic0 = '0x85496b760a4b7f8d66384b9df21b381f5d1b1e79f229a47aaf4c232edc2fe59a', 'sent', 'received') AS direction,
        assumeNotNull(topic1) AS guid,
        reinterpretAsUInt32(reverse(unhex(substring(data, 59, 8)))) AS eid,
        concat('0x', substring(assumeNotNull(topic2), 27, 40)) AS account,
        if(direction = 'sent', reinterpretAsUInt256(reverse(unhex(substring(data, 67, 64)))), NULL) AS amount_sent_ld,
        reinterpretAsUInt256(reverse(unhex(substring(data, if(direction = 'sent', 131, 67), 64)))) AS amount_received_ld
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND '{{ .env.NETWORK }}' = 'mainnet'
        AND (
            (topic0 = '0x85496b760a4b7f8d66384b9df21b381f5d1b1e79f229a47aaf4c232edc2fe59a' AND length(data) = 194)
            OR (topic0 = '0xefed6d3500546b29533b128a29e3a94d70788727f0507505ac12eaf2e578fd9c' AND length(data) = 130)
        )
        AND topic1 IS NOT NULL
        AND topic2 IS NOT NULL
),
-- The endpoint's packets in the same transactions, as (transaction, direction,
-- guid) with the app and the position of the packet event.
endpoint_packets AS (
    SELECT
        transaction_hash,
        if(topic0 = '0x1ab700d4ced0c005b164c0f789fd09fcbb0156d4c2041b8a3bfbcd961cd1567f', 'sent', 'received') AS direction,
        if(
            direction = 'sent',
            concat('0x', substring(data, 421, 64)),
            concat('0x', lower(hex(keccak256(unhex(concat(
                substring(data, 179, 16), substring(data, 59, 8), substring(data, 67, 64),
                '00007595', '000000000000000000000000', substring(data, 219, 40)
            ))))))
        ) AS guid,
        any(if(
            direction = 'sent',
            concat('0x', substring(data, 309, 40)),
            concat('0x', substring(data, 219, 40))
        )) AS oapp,
        min(log_index) AS packet_log_index
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND address GLOBAL IN (SELECT address FROM contracts WHERE role = 'endpoint')
        AND topic0 IN (
            '0x1ab700d4ced0c005b164c0f789fd09fcbb0156d4c2041b8a3bfbcd961cd1567f',
            '0x3cd5e48f9730b129dc7550f0fcea9c767b7be37837cd10e55eb35f734f4bca04'
        )
        AND transaction_hash GLOBAL IN (SELECT transaction_hash FROM oft_events)
    GROUP BY transaction_hash, direction, guid
),
confirmed AS (
    SELECT
        o.*,
        p.oapp AS oapp,
        if(o.direction = 'sent', p.packet_log_index, o.log_index) AS transfer_before
    FROM oft_events AS o
    GLOBAL LEFT JOIN endpoint_packets AS p
        ON p.transaction_hash = o.transaction_hash
        AND p.direction = o.direction
        AND p.guid = o.guid
    WHERE p.oapp = o.oft
        OR o.oft GLOBAL IN (SELECT address FROM contracts WHERE role = 'stargate_pool')
    SETTINGS join_use_nulls = 1
),
transfers AS (
    SELECT
        transaction_hash,
        log_index,
        erc20,
        from_address,
        to_address,
        value
    FROM {{ index .dep "{{external}}" "canonical_execution_erc20_transfers" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND transaction_hash GLOBAL IN (SELECT transaction_hash FROM oft_events)
),
-- The transfer that moved each event's tokens, as
-- (log_index, mechanism, token, amount).
matched AS (
    SELECT
        c.transaction_hash AS transaction_hash,
        c.log_index AS log_index,
        argMax(
            (
                t.log_index,
                multiIf(
                    c.direction = 'sent' AND t.erc20 = c.oft, 'burn',
                    c.direction = 'sent', 'lock',
                    t.erc20 = c.oft, 'mint',
                    'release'
                ),
                t.erc20,
                t.value
            ),
            (t.value = if(c.direction = 'sent', assumeNotNull(c.amount_sent_ld), c.amount_received_ld), t.log_index)
        ) AS transfer
    FROM confirmed AS c
    GLOBAL INNER JOIN transfers AS t ON t.transaction_hash = c.transaction_hash
    WHERE t.log_index < ifNull(c.transfer_before, c.log_index)
        AND (
            (c.direction = 'sent' AND t.erc20 != c.oft AND t.to_address = c.oft)
            OR (c.direction = 'sent' AND t.erc20 = c.oft AND t.to_address = '0x0000000000000000000000000000000000000000')
            OR (c.direction = 'received' AND t.erc20 != c.oft AND t.from_address = c.oft)
            OR (c.direction = 'received' AND t.erc20 = c.oft AND t.from_address = '0x0000000000000000000000000000000000000000')
        )
    GROUP BY c.transaction_hash, c.log_index
),
blocks AS (
    SELECT block_number, block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND block_number GLOBAL IN (SELECT block_number FROM oft_events)
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toUInt32(c.block_number) AS block_number,
    b.block_date_time AS block_date_time,
    toUInt32(c.transaction_index) AS transaction_index,
    c.transaction_hash AS transaction_hash,
    toUInt32(c.log_index) AS log_index,
    c.oft AS oft,
    c.oapp AS oapp,
    c.direction AS direction,
    c.guid AS guid,
    c.eid AS eid,
    c.account AS account,
    c.amount_sent_ld AS amount_sent_ld,
    c.amount_received_ld AS amount_received_ld,
    if(m.transaction_hash IS NULL, 'none', assumeNotNull(m.transfer.2)) AS mechanism,
    if(m.transaction_hash IS NULL, NULL, m.transfer.3) AS token,
    if(m.transaction_hash IS NULL, NULL, m.transfer.4) AS token_amount,
    if(m.transaction_hash IS NULL, NULL, toUInt32(m.transfer.1)) AS token_log_index
FROM confirmed AS c
GLOBAL INNER JOIN blocks AS b ON c.block_number = b.block_number
GLOBAL LEFT JOIN matched AS m
    ON m.transaction_hash = c.transaction_hash AND m.log_index = c.log_index
SETTINGS join_use_nulls = 1
