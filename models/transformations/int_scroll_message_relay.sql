---
table: int_scroll_message_relay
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
  - "{{external}}.canonical_execution_traces"
  - "{{external}}.canonical_execution_block"
---
-- One row per message from Scroll that Scroll's L1ScrollMessenger paid out or called on L1, from
-- RelayedMessage(bytes32 indexed messageHash). A relay that reverted in its target emits
-- FailedRelayedMessage instead, moves nothing, and has no row.
--
-- relayMessageWithProof(address from, address to, uint256 value, uint256 nonce, bytes message, proof) made the
-- event. It is found in the traces, so relays made through other contracts are decoded too. The messenger hashes
-- abi.encodeWithSignature("relayMessage(address,address,uint256,uint256,bytes)", from, to, value, nonce, message),
-- so the call whose arguments re-hash to the event's hash is the one that made it.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
relays AS (
    SELECT block_number, transaction_index, transaction_hash, log_index, address, assumeNotNull(topic1) AS message_hash
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND address = '0x6774bcbd5cecef1336b5300fb5186a12ddd8b367'
        AND topic0 = '0x4641df4a962071e12719d8c8c8e5ac7fc4d97b927346a3d7a335b1f7517e133c'
        AND topic1 IS NOT NULL
),
calls AS (
    SELECT
        transaction_hash,
        action_from AS caller,
        assumeNotNull(action_input) AS input,
        11 + 2 * reinterpretAsUInt64(reverse(unhex(substring(input, 315, 16)))) AS message_at,
        reinterpretAsUInt64(reverse(unhex(substring(input, message_at + 48, 16)))) AS message_size,
        lower(concat('0x', substring(input, 35, 40))) AS message_sender,
        lower(concat('0x', substring(input, 99, 40))) AS message_target,
        reinterpretAsUInt256(reverse(unhex(substring(input, 139, 64)))) AS message_value,
        lower(concat('0x', hex(keccak256(unhex(concat(
            '8ef1332e',
            substring(input, 11, 256),
            leftPad('a0', 64, '0'),
            substring(input, message_at, 64 + 64 * intDiv(message_size + 31, 32))
        )))))) AS message_hash
    FROM {{ index .dep "{{external}}" "canonical_execution_traces" "helpers" "from" }}
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND (block_number, transaction_hash) GLOBAL IN (SELECT block_number, transaction_hash FROM relays)
        AND action_to = '0x6774bcbd5cecef1336b5300fb5186a12ddd8b367'
        AND action_call_type = 'call'
        AND startsWith(ifNull(action_input, ''), '0xc311b6fc')
        -- The message offset and length must point inside the calldata.
        AND length(input) >= 11 + 64 * 7
        AND message_at + 64 + 2 * message_size <= length(input) + 1
),
blocks AS (
    SELECT block_number, block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toUInt32(r.block_number) AS block_number,
    b.block_date_time AS block_date_time,
    toUInt32(r.transaction_index) AS transaction_index,
    r.transaction_hash AS transaction_hash,
    r.log_index AS log_index,
    r.message_hash AS message_hash,
    c.message_sender AS message_sender,
    c.message_target AS message_target,
    c.message_value AS message_value,
    toUInt32(c.message_size) AS message_data_size,
    c.caller AS caller
FROM relays AS r
GLOBAL INNER JOIN blocks AS b ON b.block_number = r.block_number
GLOBAL LEFT JOIN (SELECT * EXCEPT (input, message_at) FROM calls LIMIT 1 BY transaction_hash, message_hash) AS c
    ON c.transaction_hash = r.transaction_hash
    AND c.message_hash = r.message_hash
SETTINGS join_use_nulls = 1
