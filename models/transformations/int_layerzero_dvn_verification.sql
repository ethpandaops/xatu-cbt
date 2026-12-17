---
table: int_layerzero_dvn_verification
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
-- Every packet verification a DVN submitted to a LayerZero receive library in
-- dim_bridge_contract, one row per PayloadVerified(address dvn, bytes header,
-- uint256 confirmations, bytes32 proofHash). proofHash is the payload hash the
-- DVN vouches for. The 81-byte packet header starts at byte 160 of the event
-- data: version (1 byte), nonce (8), srcEid (4), sender (32), dstEid (4) and
-- receiver (32).
--
-- Any account can call verify on the library, so dvn is whoever called it.
-- Only the DVNs in the receiving app's configuration count towards committing
-- the packet, but the rest are recorded too.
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
        address,
        data
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND topic0 = '0x2cb0eed7538baeae4c6fde038c0fd0384d27de0dd55a228c65847bda6aa1ab56'
        AND address GLOBAL IN (
            SELECT address
            FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
            WHERE protocol = 'layerzero_v2' AND role = 'receive_library'
        )
        AND substring(data, 67, 64) = '0000000000000000000000000000000000000000000000000000000000000080'
        AND substring(data, 259, 64) = '0000000000000000000000000000000000000000000000000000000000000051'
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
    toUInt32(l.block_number) AS block_number,
    b.block_date_time AS block_date_time,
    toUInt32(l.transaction_index) AS transaction_index,
    l.transaction_hash AS transaction_hash,
    toUInt32(l.log_index) AS log_index,
    l.address AS library,
    concat('0x', substring(l.data, 27, 40)) AS dvn,
    reinterpretAsUInt32(reverse(unhex(substring(l.data, 341, 8)))) AS src_eid,
    concat('0x', substring(l.data, 349, 64)) AS sender,
    reinterpretAsUInt64(reverse(unhex(substring(l.data, 325, 16)))) AS nonce,
    reinterpretAsUInt32(reverse(unhex(substring(l.data, 413, 8)))) AS dst_eid,
    concat('0x', substring(l.data, 445, 40)) AS receiver,
    concat('0x', substring(l.data, 195, 64)) AS payload_hash,
    toUInt64(least(reinterpretAsUInt256(reverse(unhex(substring(l.data, 131, 64)))), toUInt256(18446744073709551615))) AS confirmations
FROM logs AS l
GLOBAL INNER JOIN blocks AS b ON l.block_number = b.block_number
