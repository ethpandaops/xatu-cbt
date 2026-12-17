---
table: fct_op_dispute_game
type: scheduled
schedule: "@every 10m"
tags:
  - execution
  - bridge
dependencies:
  - "{{transformation}}.int_op_dispute_game"
  - "{{transformation}}.int_op_dispute_game_event"
---
-- The current state of every OP Stack dispute game: its creation, how many
-- moves were posted against it and how it resolved. Each run rewrites every
-- game, so moves and resolutions after creation are picked up.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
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
    g.chain,
    g.shared_with,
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
FROM {{ index .dep "{{transformation}}" "int_op_dispute_game" "helpers" "from" }} AS g FINAL
GLOBAL LEFT JOIN events AS e ON e.game_address = g.game_address
SETTINGS join_use_nulls = 1
