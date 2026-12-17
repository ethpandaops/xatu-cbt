---
table: int_layerzero_packet_sent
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
-- Every packet sent out of Ethereum through the LayerZero EndpointV2 in
-- dim_bridge_contract, one row per PacketSent(bytes encodedPayload, bytes
-- options, address sendLibrary). The packet is encoded as version (1 byte),
-- nonce (8), srcEid (4), sender (32), dstEid (4), receiver (32), guid (32) and
-- the message, from byte 128 of the event data.
--
-- The send library pays its workers just before the endpoint emits PacketSent:
-- SendUln302 emits ExecutorFeePaid(address executor, uint256 fee) and then
-- DVNFeePaid(address[] requiredDVNs, address[] optionalDVNs, uint256[] fees).
-- DVNs and the treasury can emit their own logs in between, so each packet
-- takes the closest earlier fee events in its transaction.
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
    WHERE protocol = 'layerzero_v2' AND role IN ('endpoint', 'send_library')
),
logs AS (
    SELECT
        block_number,
        transaction_index,
        transaction_hash,
        log_index,
        address,
        topic0,
        data
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND address GLOBAL IN (SELECT address FROM contracts)
        AND topic0 IN (
            '0x1ab700d4ced0c005b164c0f789fd09fcbb0156d4c2041b8a3bfbcd961cd1567f',
            '0x07ea52d82345d6e838192107d8fd7123d9c2ec8e916cd0aad13fd2b60db24644',
            '0x61ed099e74a97a1d7f8bb0952a88ca8b7b8ebd00c126ea04671f92a81213318a'
        )
),
packets AS (
    SELECT
        block_number,
        transaction_index,
        transaction_hash,
        log_index,
        data,
        toUInt32(reinterpretAsUInt256(reverse(unhex(substring(data, 195, 64))))) AS payload_size,
        toUInt32(reinterpretAsUInt256(reverse(unhex(substring(data, 67, 64))))) AS options_offset
    FROM logs
    WHERE topic0 = '0x1ab700d4ced0c005b164c0f789fd09fcbb0156d4c2041b8a3bfbcd961cd1567f'
        AND address GLOBAL IN (SELECT address FROM contracts WHERE role = 'endpoint')
        AND substring(data, 3, 64) = '0000000000000000000000000000000000000000000000000000000000000060'
),
dvn_fees AS (
    SELECT
        transaction_hash,
        log_index,
        address AS send_library,
        data,
        toUInt32(reinterpretAsUInt256(reverse(unhex(substring(data, 3, 64))))) AS required_offset,
        toUInt32(reinterpretAsUInt256(reverse(unhex(substring(data, 67, 64))))) AS optional_offset,
        toUInt32(reinterpretAsUInt256(reverse(unhex(substring(data, 131, 64))))) AS fees_offset,
        toUInt32(reinterpretAsUInt256(reverse(unhex(substring(data, 3 + 2 * required_offset, 64))))) AS required_count,
        toUInt32(reinterpretAsUInt256(reverse(unhex(substring(data, 3 + 2 * optional_offset, 64))))) AS optional_count,
        toUInt32(reinterpretAsUInt256(reverse(unhex(substring(data, 3 + 2 * fees_offset, 64))))) AS fees_count,
        arrayMap(
            i -> concat('0x', substring(data, 27 + 2 * (required_offset + 32 + 32 * i), 40)),
            range(required_count)
        ) AS required_dvns,
        arrayMap(
            i -> concat('0x', substring(data, 27 + 2 * (optional_offset + 32 + 32 * i), 40)),
            range(optional_count)
        ) AS optional_dvns,
        arrayMap(
            i -> reinterpretAsUInt256(reverse(unhex(substring(data, 3 + 2 * (fees_offset + 32 + 32 * i), 64)))),
            range(fees_count)
        ) AS dvn_fees
    FROM logs
    WHERE topic0 = '0x07ea52d82345d6e838192107d8fd7123d9c2ec8e916cd0aad13fd2b60db24644'
        AND address GLOBAL IN (SELECT address FROM contracts WHERE role = 'send_library')
),
executor_fees AS (
    SELECT
        transaction_hash,
        log_index,
        address AS send_library,
        concat('0x', substring(data, 27, 40)) AS executor,
        reinterpretAsUInt256(reverse(unhex(substring(data, 67, 64)))) AS fee
    FROM logs
    WHERE topic0 = '0x61ed099e74a97a1d7f8bb0952a88ca8b7b8ebd00c126ea04671f92a81213318a'
        AND address GLOBAL IN (SELECT address FROM contracts WHERE role = 'send_library')
),
blocks AS (
    SELECT block_number, block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND block_number GLOBAL IN (SELECT block_number FROM packets)
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toUInt32(p.block_number) AS block_number,
    b.block_date_time AS block_date_time,
    toUInt32(p.transaction_index) AS transaction_index,
    p.transaction_hash AS transaction_hash,
    toUInt32(p.log_index) AS log_index,
    concat('0x', substring(p.data, 421, 64)) AS guid,
    reinterpretAsUInt64(reverse(unhex(substring(p.data, 261, 16)))) AS nonce,
    reinterpretAsUInt32(reverse(unhex(substring(p.data, 277, 8)))) AS src_eid,
    concat('0x', substring(p.data, 309, 40)) AS sender,
    reinterpretAsUInt32(reverse(unhex(substring(p.data, 349, 8)))) AS dst_eid,
    concat('0x', substring(p.data, 357, 64)) AS receiver,
    toUInt32(greatest(p.payload_size, 113) - 113) AS message_size,
    concat('0x', substring(
        p.data,
        3 + 2 * (p.options_offset + 32),
        2 * toUInt32(reinterpretAsUInt256(reverse(unhex(substring(p.data, 3 + 2 * p.options_offset, 64)))))
    )) AS options,
    concat('0x', substring(p.data, 155, 40)) AS send_library,
    x.executor AS executor,
    x.fee AS executor_fee,
    d.required_dvns AS required_dvns,
    d.optional_dvns AS optional_dvns,
    d.dvn_fees AS dvn_fees
FROM packets AS p
GLOBAL INNER JOIN blocks AS b ON p.block_number = b.block_number
GLOBAL ASOF LEFT JOIN dvn_fees AS d
    ON d.transaction_hash = p.transaction_hash
    AND d.send_library = concat('0x', substring(p.data, 155, 40))
    AND d.log_index < p.log_index
GLOBAL ASOF LEFT JOIN executor_fees AS x
    ON x.transaction_hash = p.transaction_hash
    AND x.send_library = concat('0x', substring(p.data, 155, 40))
    AND x.log_index < p.log_index
SETTINGS join_use_nulls = 1
