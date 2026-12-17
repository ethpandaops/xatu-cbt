---
table: fct_op_dispute_game
type: scheduled
schedule: "@every 1h"
tags:
  - execution
  - bridge
dependencies:
  - "{{transformation}}.int_op_dispute_game"
  - "{{transformation}}.int_op_dispute_game_event"
  - "{{transformation}}.dim_bridge_contract"
---
-- The current state of every dispute game of the OP Stack chains in
-- dim_bridge_contract: its creation, how many moves were posted against it and
-- how it resolved. Each run rewrites every game and deletes the rows of earlier
-- runs, so later moves and resolutions, and registry changes, are picked up.
-- game_index is the game's position in its factory, as gameAtIndex numbers it,
-- which holds once int_op_dispute_game has every game since the factory's creation.
-- dim_bridge_contract is scheduled, so it gives this model no ordering. Until its
-- first run has loaded the OP Stack contracts, this first statement fails the
-- run on mainnet, and the DELETE below never clears the table against an empty
-- registry. Other networks have no registry rows, and get no rows here.
SELECT throwIf(
    (
        SELECT count()
        FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
        WHERE role = 'dispute_game_factory' AND protocol = 'op_stack'
    ) = 0 AND '{{ .env.NETWORK }}' = 'mainnet',
    'dim_bridge_contract has no OP Stack contracts yet'
);

INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
factories AS (
    SELECT address, any(chain) AS chain, any(shared_with) AS shared_with
    FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
    WHERE role = 'dispute_game_factory' AND protocol = 'op_stack'
    GROUP BY address
),
events AS (
    SELECT
        game_address,
        countIf(event_name = 'move') AS move_count,
        maxIf(block_date_time, event_name = 'move') AS last_move_date_time,
        anyIf(status, event_name = 'resolved') AS resolved_status,
        minIf(block_number, event_name = 'resolved') AS resolved_block_number,
        minIf(block_date_time, event_name = 'resolved') AS resolved_date_time,
        countIf(event_name = 'resolved') AS resolutions
    FROM {{ index .dep "{{transformation}}" "int_op_dispute_game_event" "helpers" "from" }} FINAL
    GROUP BY game_address
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    f.chain AS chain,
    f.shared_with AS shared_with,
    g.factory,
    g.game_index,
    g.game_address,
    g.game_type,
    g.root_claim,
    g.l2_sequence_number,
    g.creator,
    g.bond,
    g.block_number AS created_block_number,
    g.block_date_time AS created_date_time,
    toUInt32(ifNull(e.move_count, 0)) AS move_count,
    if(ifNull(e.move_count, 0) > 0, e.last_move_date_time, NULL) AS last_move_date_time,
    multiIf(
        ifNull(e.resolutions, 0) = 0, 'in_progress',
        e.resolved_status = 1, 'challenger_wins',
        e.resolved_status = 2, 'defender_wins',
        'unknown'
    ) AS status,
    if(ifNull(e.resolutions, 0) > 0, e.resolved_block_number, NULL) AS resolved_block_number,
    if(ifNull(e.resolutions, 0) > 0, e.resolved_date_time, NULL) AS resolved_date_time
FROM (
    -- Numbered before the joins: a window function in the same SELECT as these
    -- GLOBAL joins with join_use_nulls shifts the joined columns by one.
    SELECT *, toUInt64(row_number() OVER (PARTITION BY factory ORDER BY block_number, log_index) - 1) AS game_index
    FROM {{ index .dep "{{transformation}}" "int_op_dispute_game" "helpers" "from" }} FINAL
) AS g
GLOBAL INNER JOIN factories AS f ON f.address = g.factory
GLOBAL LEFT JOIN events AS e ON e.game_address = g.game_address
SETTINGS join_use_nulls = 1;

DELETE FROM
  `{{ .self.database }}`.`{{ .self.table }}{{ if .clickhouse.cluster }}{{ .clickhouse.local_suffix }}{{ end }}`
{{ if .clickhouse.cluster }}
  ON CLUSTER '{{ .clickhouse.cluster }}'
{{ end }}
WHERE updated_date_time < fromUnixTimestamp({{ .task.start }})
{{ if .clickhouse.cluster }}
SETTINGS lightweight_deletes_sync = 0
{{ end }};
