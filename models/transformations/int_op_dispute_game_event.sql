---
table: int_op_dispute_game_event
type: incremental
interval:
  type: block
  max: 50000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1m"
tags:
  - execution
  - bridge
dependencies:
  - "{{transformation}}.int_op_dispute_game"
  - "{{external}}.canonical_execution_logs"
  - "{{external}}.canonical_execution_block"
---
-- Moves and resolutions of the games in int_op_dispute_game:
--   Move(uint256 indexed parentIndex, bytes32 indexed claim, address indexed claimant)
--   Resolved(uint8 indexed status)
-- Some game types, such as Base's 621, emit Resolved with the status unindexed,
-- in the data.
-- A game only emits events after it is created, so this model follows
-- int_op_dispute_game and reads the games it already holds.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
logs AS (
    SELECT block_number, transaction_hash, log_index, address, topic0, topic1, topic2, topic3, data
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND topic0 IN (
            '0x9b3245740ec3b155098a55be84957a4da13eaf7f14a8bc6f53126c0b9350f2be',
            '0x5e186f09b9c93491f14e277eea7faa5de6a2d4bda75a79af7a3684fbfb42da60'
        )
        AND (topic0 = '0x5e186f09b9c93491f14e277eea7faa5de6a2d4bda75a79af7a3684fbfb42da60'
            OR (topic1 IS NOT NULL AND topic2 IS NOT NULL AND topic3 IS NOT NULL))
        AND address GLOBAL IN (
            SELECT game_address
            FROM {{ index .dep "{{transformation}}" "int_op_dispute_game" "helpers" "from" }} FINAL
            WHERE block_number <= {{ .bounds.end }}
        )
),
blocks AS (
    SELECT block_number, block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    l.address AS game_address,
    if(l.topic0 = '0x9b3245740ec3b155098a55be84957a4da13eaf7f14a8bc6f53126c0b9350f2be', 'move', 'resolved') AS event_name,
    toUInt32(l.block_number) AS block_number,
    b.block_date_time AS block_date_time,
    l.transaction_hash AS transaction_hash,
    l.log_index AS log_index,
    if(event_name = 'move', reinterpretAsUInt64(reverse(unhex(substring(assumeNotNull(l.topic1), 51, 16)))), NULL) AS parent_index,
    if(event_name = 'move', CAST(lower(assumeNotNull(l.topic2)) AS FixedString(66)), NULL) AS claim,
    if(event_name = 'move', lower(concat('0x', substring(assumeNotNull(l.topic3), 27, 40))), NULL) AS claimant,
    if(
        event_name = 'resolved',
        reinterpretAsUInt8(unhex(substring(ifNull(l.topic1, ifNull(l.data, '')), 65, 2))),
        NULL
    ) AS status
FROM logs AS l
GLOBAL INNER JOIN blocks AS b ON b.block_number = l.block_number
