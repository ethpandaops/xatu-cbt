---
table: int_layerzero_lz_receive_call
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
  - "{{external}}.canonical_execution_traces"
  - "{{external}}.canonical_execution_block"
  - "{{transformation}}.dim_bridge_contract"
---
-- Every attempt to execute a LayerZero packet on Ethereum: one row per call to
-- lzReceive((uint32 srcEid, bytes32 sender, uint64 nonce) origin, address
-- receiver, bytes32 guid, bytes message, bytes extraData) on the EndpointV2 in
-- dim_bridge_contract. A reverted attempt leaves no event, so traces are the
-- only record of executions that failed outright, as opposed to the ones an
-- executor reported with LzReceiveAlert.
--
-- succeeded is true when the call frame, every ancestor frame and the
-- transaction's root frame finished without an error, so its state changes
-- were kept. Anyone can call lzReceive, so payload_hash, keccak256 of the guid
-- and message passed, tells an attempt at the committed packet from one with
-- made-up contents, which the endpoint rejects.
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
calls AS (
    SELECT
        block_number,
        transaction_index,
        transaction_hash,
        internal_index,
        ifNull(trace_address, '') AS trace_address,
        action_from AS caller,
        action_value AS value,
        action_gas AS gas,
        result_gas_used AS gas_used,
        nullIf(error, '') AS error,
        assumeNotNull(action_input) AS input,
        toUInt32(reinterpretAsUInt256(reverse(unhex(substring(input, 331, 64))))) AS message_offset
    FROM {{ index .dep "{{external}}" "canonical_execution_traces" "helpers" "from" }}
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND action_to GLOBAL IN (
            SELECT address
            FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
            WHERE protocol = 'layerzero_v2' AND role = 'endpoint'
        )
        AND action_call_type = 'call'
        AND startsWith(action_input, '0x0c0c389e')
        AND length(action_input) >= 394
),
-- Errored frames in the same transactions, as (internal_index, trace_address).
-- The root frame's trace_address is empty.
errored_frames AS (
    SELECT
        block_number,
        transaction_hash,
        groupArray((internal_index, ifNull(trace_address, ''))) AS frames
    FROM {{ index .dep "{{external}}" "canonical_execution_traces" "helpers" "from" }}
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND error IS NOT NULL AND error != ''
        AND (block_number, transaction_hash) GLOBAL IN (
            SELECT block_number, transaction_hash FROM calls
        )
    GROUP BY block_number, transaction_hash
),
blocks AS (
    SELECT block_number, block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND block_number GLOBAL IN (SELECT block_number FROM calls)
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toUInt32(c.block_number) AS block_number,
    b.block_date_time AS block_date_time,
    toUInt32(c.transaction_index) AS transaction_index,
    c.transaction_hash AS transaction_hash,
    c.internal_index AS internal_index,
    c.trace_address AS trace_address,
    reinterpretAsUInt32(reverse(unhex(substring(c.input, 67, 8)))) AS src_eid,
    concat('0x', substring(c.input, 75, 64)) AS sender,
    reinterpretAsUInt64(reverse(unhex(substring(c.input, 187, 16)))) AS nonce,
    concat('0x', substring(c.input, 227, 40)) AS receiver,
    concat('0x', substring(c.input, 267, 64)) AS guid,
    concat('0x', lower(hex(keccak256(unhex(concat(
        substring(c.input, 267, 64),
        substring(
            c.input,
            11 + 2 * (c.message_offset + 32),
            2 * toUInt32(reinterpretAsUInt256(reverse(unhex(substring(c.input, 11 + 2 * c.message_offset, 64)))))
        )
    )))))) AS payload_hash,
    c.caller AS caller,
    c.value AS value,
    c.gas AS gas,
    c.gas_used AS gas_used,
    c.error AS error,
    -- An ancestor always comes before its descendants in internal_index, which
    -- keeps stale rows from an earlier load of the same transaction, numbered
    -- differently, from matching.
    c.error IS NULL AND NOT arrayExists(
        f -> f.1 < c.internal_index
            AND (f.2 = '' OR startsWith(c.trace_address, concat(f.2, '_'))),
        e.frames
    ) AS succeeded
FROM calls AS c
GLOBAL INNER JOIN blocks AS b ON c.block_number = b.block_number
GLOBAL LEFT JOIN errored_frames AS e
    ON c.block_number = e.block_number
    AND c.transaction_hash = e.transaction_hash
