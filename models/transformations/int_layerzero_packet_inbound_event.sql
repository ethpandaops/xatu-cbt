---
table: int_layerzero_packet_inbound_event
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
  - layerzero
dependencies:
  - "{{external}}.canonical_execution_logs"
  - "{{external}}.canonical_execution_block"
  - "{{transformation}}.dim_bridge_contract"
---
-- What the LayerZero EndpointV2 in dim_bridge_contract recorded about packets
-- arriving on Ethereum, one row per event. A packet is identified by its origin
-- (source endpoint ID, sender and nonce) and its receiver on Ethereum.
--   PacketVerified((uint32 srcEid, bytes32 sender, uint64 nonce) origin, address receiver, bytes32 payloadHash)
--     the receive library committed the payload hash, so the packet can execute
--   PacketDelivered((uint32 srcEid, bytes32 sender, uint64 nonce) origin, address receiver)
--     the packet was executed through lzReceive, or the receiver cleared it
--     without executing it
--   LzReceiveAlert(address indexed receiver, address indexed executor, Origin origin, bytes32 guid,
--                  uint256 gas, uint256 value, bytes message, bytes extraData, bytes reason)
--     an account reports that lzReceive reverted, with the revert data. The
--     endpoint does not check who calls it, so executor is the caller, and
--     payload_hash, keccak256 of the guid and message it reports, shows
--     whether it is about the committed packet.
--   PacketNilified(uint32 srcEid, bytes32 sender, address receiver, uint64 nonce, bytes32 payloadHash)
--   PacketBurnt(uint32 srcEid, bytes32 sender, address receiver, uint64 nonce, bytes32 payloadHash)
--   InboundNonceSkipped(uint32 srcEid, bytes32 sender, address receiver, uint64 nonce)
--     the receiver's delegate voided or skipped the packet
--
-- guid is computed as the endpoint does, keccak256 of nonce, srcEid, sender,
-- dstEid and receiver packed together, with 30101 as dstEid, Ethereum's
-- endpoint ID. It joins these events to OFTReceived and to the call traces.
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
logs AS (
    SELECT
        block_number,
        transaction_index,
        transaction_hash,
        log_index,
        topic0,
        topic1,
        topic2,
        data
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND address GLOBAL IN (
            SELECT address
            FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
            WHERE protocol = 'layerzero_v2' AND role = 'endpoint'
        )
        AND topic0 IN (
            '0x0d87345f3d1c929caba93e1c3821b54ff3512e12b66aa3cfe54b6bcbc17e59b4',
            '0x3cd5e48f9730b129dc7550f0fcea9c767b7be37837cd10e55eb35f734f4bca04',
            '0x7edfa10fe10193301ad8a8bea7e968c7bcabcc64981f368e3aeada40ce26ae2c',
            '0xaf0450c392c4f702515a457a362328c8aa21916048ca6d0419e248b30cb55292',
            '0x7f68a37a6e69a0de35024a234558f9efe4b33b58657753d21eaaa82d51c3510e',
            '0x28f40053783033ef755556a0c3315379141f51a33aed8334174ffbadd90bde48'
        )
),
decoded AS (
    SELECT
        *,
        multiIf(
            topic0 = '0x0d87345f3d1c929caba93e1c3821b54ff3512e12b66aa3cfe54b6bcbc17e59b4', 'packet_verified',
            topic0 = '0x3cd5e48f9730b129dc7550f0fcea9c767b7be37837cd10e55eb35f734f4bca04', 'packet_delivered',
            topic0 = '0x7edfa10fe10193301ad8a8bea7e968c7bcabcc64981f368e3aeada40ce26ae2c', 'lz_receive_alert',
            topic0 = '0xaf0450c392c4f702515a457a362328c8aa21916048ca6d0419e248b30cb55292', 'packet_nilified',
            topic0 = '0x7f68a37a6e69a0de35024a234558f9efe4b33b58657753d21eaaa82d51c3510e', 'packet_burnt',
            'inbound_nonce_skipped'
        ) AS event_name,
        substring(data, 59, 8) AS src_eid_hex,
        substring(data, 67, 64) AS sender_hex,
        multiIf(
            event_name IN ('packet_verified', 'packet_delivered', 'lz_receive_alert'), substring(data, 179, 16),
            substring(data, 243, 16)
        ) AS nonce_hex,
        multiIf(
            event_name IN ('packet_verified', 'packet_delivered'), substring(data, 219, 40),
            event_name = 'lz_receive_alert', substring(assumeNotNull(topic1), 27, 40),
            substring(data, 155, 40)
        ) AS receiver_hex,
        if(
            event_name = 'lz_receive_alert',
            toUInt32(reinterpretAsUInt256(reverse(unhex(substring(data, 387, 64))))),
            0
        ) AS message_offset,
        if(
            event_name = 'lz_receive_alert',
            toUInt32(reinterpretAsUInt256(reverse(unhex(substring(data, 515, 64))))),
            0
        ) AS reason_offset
    FROM logs
    WHERE topic0 != '0x7edfa10fe10193301ad8a8bea7e968c7bcabcc64981f368e3aeada40ce26ae2c'
        OR (topic1 IS NOT NULL AND topic2 IS NOT NULL)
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
    toUInt32(d.block_number) AS block_number,
    b.block_date_time AS block_date_time,
    toUInt32(d.transaction_index) AS transaction_index,
    d.transaction_hash AS transaction_hash,
    toUInt32(d.log_index) AS log_index,
    d.event_name AS event_name,
    reinterpretAsUInt32(reverse(unhex(d.src_eid_hex))) AS src_eid,
    concat('0x', d.sender_hex) AS sender,
    reinterpretAsUInt64(reverse(unhex(d.nonce_hex))) AS nonce,
    concat('0x', d.receiver_hex) AS receiver,
    concat('0x', lower(hex(keccak256(unhex(concat(
        d.nonce_hex, d.src_eid_hex, d.sender_hex, '00007595', '000000000000000000000000', d.receiver_hex
    )))))) AS guid,
    multiIf(
        d.event_name IN ('packet_verified', 'packet_nilified', 'packet_burnt'),
        concat('0x', substring(d.data, 259, 64)),
        d.event_name = 'lz_receive_alert',
        concat('0x', lower(hex(keccak256(unhex(concat(
            substring(d.data, 195, 64),
            substring(
                d.data,
                3 + 2 * (d.message_offset + 32),
                2 * toUInt32(reinterpretAsUInt256(reverse(unhex(substring(d.data, 3 + 2 * d.message_offset, 64)))))
            )
        )))))),
        NULL
    ) AS payload_hash,
    if(d.event_name = 'lz_receive_alert', concat('0x', substring(assumeNotNull(d.topic2), 27, 40)), NULL) AS executor,
    if(d.event_name = 'lz_receive_alert', reinterpretAsUInt256(reverse(unhex(substring(d.data, 259, 64)))), NULL) AS gas,
    if(d.event_name = 'lz_receive_alert', reinterpretAsUInt256(reverse(unhex(substring(d.data, 323, 64)))), NULL) AS value,
    if(
        d.event_name = 'lz_receive_alert',
        concat('0x', substring(
            d.data,
            3 + 2 * (d.reason_offset + 32),
            2 * toUInt32(reinterpretAsUInt256(reverse(unhex(substring(d.data, 3 + 2 * d.reason_offset, 64)))))
        )),
        NULL
    ) AS reason
FROM decoded AS d
GLOBAL INNER JOIN blocks AS b ON d.block_number = b.block_number
