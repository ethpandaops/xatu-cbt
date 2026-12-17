---
table: int_op_dispute_game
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
  - "{{external}}.canonical_execution_logs"
  - "{{external}}.canonical_execution_traces"
  - "{{external}}.canonical_execution_block"
  - "{{transformation}}.dim_bridge_contract"
---
-- One row per DisputeGameCreated(address indexed disputeProxy, uint32 indexed
-- gameType, bytes32 indexed rootClaim) from an OP Stack DisputeGameFactory in
-- dim_bridge_contract.
--
-- game_index is the game's position in its factory, which is how a withdrawal
-- proof names its game: the games this table already holds for the factory,
-- plus the game's place among this range's games. That needs every earlier
-- block of the factory processed first, so the model fills forward from its
-- start without gaps and has no backfill. Its start must be at or before the
-- creation of the oldest factory.
--
-- The factory call that created the game supplies the creator, the bond and the
-- L2 position the game claims: the first word of the extra data, which is an L2
-- block number, or for super-root games the uint64 timestamp after the version
-- byte. create(uint32,bytes32,bytes) and
-- createWithInitData(uint32,bytes32,bytes,bytes) both put the extra data third.
-- The calls in a transaction match its events in order.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
factories AS (
    SELECT address, any(chain) AS chain, any(shared_with) AS shared_with
    FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
    WHERE role = 'dispute_game_factory' AND protocol = 'op_stack'
    GROUP BY address
),
created AS (
    SELECT
        block_number,
        transaction_hash,
        log_index,
        address AS factory,
        lower(concat('0x', substring(assumeNotNull(topic1), 27, 40))) AS game_address,
        toUInt32(reinterpretAsUInt64(reverse(unhex(substring(assumeNotNull(topic2), 51, 16))))) AS game_type,
        CAST(lower(assumeNotNull(topic3)) AS FixedString(66)) AS root_claim,
        row_number() OVER (PARTITION BY transaction_hash, address ORDER BY log_index) AS nth_in_tx
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND address GLOBAL IN (SELECT address FROM factories)
        AND topic0 = '0x5b565efe82411da98814f356d0e7bcb8f0219b8d970307c5afb4a6903a8b2e35'
        AND topic1 IS NOT NULL AND topic2 IS NOT NULL AND topic3 IS NOT NULL
),
create_calls AS (
    SELECT
        transaction_hash,
        action_to AS factory,
        action_from AS creator,
        action_value AS bond,
        assumeNotNull(action_input) AS input,
        11 + 2 * reinterpretAsUInt64(reverse(unhex(substring(input, 187, 16)))) AS extra_data,
        reinterpretAsUInt64(reverse(unhex(substring(input, extra_data + 48, 16)))) AS extra_data_size,
        multiIf(
            -- Super-root games pack a version byte of 1 and a uint64 timestamp.
            extra_data_size >= 9 AND extra_data_size != 32 AND substring(input, extra_data + 64, 2) = '01',
            reinterpretAsUInt64(reverse(unhex(substring(input, extra_data + 66, 16)))),
            extra_data_size >= 32,
            reinterpretAsUInt64(reverse(unhex(substring(input, extra_data + 112, 16)))),
            NULL
        ) AS l2_sequence_number,
        row_number() OVER (PARTITION BY transaction_hash, action_to ORDER BY internal_index) AS nth_in_tx
    FROM {{ index .dep "{{external}}" "canonical_execution_traces" "helpers" "from" }}
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND transaction_hash GLOBAL IN (SELECT transaction_hash FROM created)
        AND action_to GLOBAL IN (SELECT address FROM factories)
        AND action_call_type = 'call'
        AND (startsWith(action_input, '0x82ecf2f6') OR startsWith(action_input, '0x1011f377'))
        AND (error IS NULL OR error = '')
),
prior AS (
    SELECT factory, count() AS games
    FROM `{{ .self.database }}`.`{{ .self.table }}` FINAL
    WHERE block_number < {{ .bounds.start }}
    GROUP BY factory
),
blocks AS (
    SELECT block_number, block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND block_number GLOBAL IN (SELECT block_number FROM created)
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    f.chain AS chain,
    f.shared_with AS shared_with,
    c.factory AS factory,
    ifNull(pr.games, 0) + row_number() OVER (PARTITION BY c.factory ORDER BY c.block_number, c.log_index) - 1 AS game_index,
    c.game_address AS game_address,
    c.game_type AS game_type,
    c.root_claim AS root_claim,
    cc.l2_sequence_number AS l2_sequence_number,
    cc.creator AS creator,
    cc.bond AS bond,
    toUInt32(c.block_number) AS block_number,
    b.block_date_time AS block_date_time,
    c.transaction_hash AS transaction_hash,
    c.log_index AS log_index
FROM created AS c
GLOBAL INNER JOIN factories AS f ON f.address = c.factory
GLOBAL INNER JOIN blocks AS b ON b.block_number = c.block_number
GLOBAL LEFT JOIN prior AS pr ON pr.factory = c.factory
GLOBAL LEFT JOIN create_calls AS cc
    ON cc.transaction_hash = c.transaction_hash
    AND cc.factory = c.factory
    AND cc.nth_in_tx = c.nth_in_tx
SETTINGS join_use_nulls = 1
