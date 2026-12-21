---
table: int_slot_proposer_client
type: incremental
interval:
  type: slot
  max: 86400
schedules:
  forwardfill: "@every 5m"
  backfill: "@every 1m"
tags:
  - slot
  - block
  - proposer
  - graffiti
  - client
dependencies:
  - "{{transformation}}.fct_slot_payload_outcome"
  - "{{transformation}}.fct_block_graffiti"
  - - "{{transformation}}.fct_slot_payload_outcome"
    - "{{transformation}}.fct_block_graffiti_head"
---
-- The outcome table in the OR group keeps the head graffiti from bounding the range: it only holds orphan graffiti
-- from late 2026, and before that orphans fall back to the proposer's earlier canonical graffiti like missed slots.
-- A slot's own block decides when its graffiti names a client: the canonical graffiti for canonical blocks and the
-- head graffiti for orphans. Otherwise the proposer's latest canonical block before the slot, within 365 days, that
-- names a client stands in.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    slots AS (
        SELECT slot, slot_start_date_time, proposer_validator_index, block_root
        FROM {{ index .dep "{{transformation}}" "fct_slot_payload_outcome" "helpers" "from" }} FINAL
        WHERE slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
    ),
    own AS (
        SELECT block_root, any(consensus_client) AS consensus_client
        FROM (
            SELECT block_root, consensus_client
            FROM {{ index .dep "{{transformation}}" "fct_block_graffiti" "helpers" "from" }} FINAL
            WHERE slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
              AND consensus_client != 'unknown'

            UNION ALL

            SELECT block_root, consensus_client
            FROM {{ index .dep "{{transformation}}" "fct_block_graffiti_head" "helpers" "from" }} FINAL
            WHERE slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
              AND consensus_client != 'unknown'
        )
        GROUP BY block_root
    ),
    named AS (
        SELECT proposer_index, slot_start_date_time, consensus_client
        FROM {{ index .dep "{{transformation}}" "fct_block_graffiti" "helpers" "from" }} FINAL
        WHERE slot_start_date_time >= fromUnixTimestamp({{ .bounds.start }}) - INTERVAL 365 DAY
          AND slot_start_date_time < fromUnixTimestamp({{ .bounds.end }})
          AND consensus_client != 'unknown'
          AND proposer_index GLOBAL IN (SELECT proposer_validator_index FROM slots)
    ),
    resolved AS (
        SELECT
            s.slot AS slot,
            s.slot_start_date_time AS slot_start_date_time,
            s.proposer_validator_index AS proposer_validator_index,
            o.consensus_client AS own_client,
            if(n.slot_start_date_time >= s.slot_start_date_time - INTERVAL 365 DAY, n.consensus_client, NULL) AS inferred_client
        FROM slots AS s
        GLOBAL LEFT JOIN own AS o ON s.block_root = o.block_root
        GLOBAL ASOF LEFT JOIN named AS n
            ON s.proposer_validator_index = n.proposer_index AND s.slot_start_date_time > n.slot_start_date_time
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    slot,
    slot_start_date_time,
    proposer_validator_index,
    coalesce(own_client, inferred_client, 'unknown') AS consensus_client,
    multiIf(own_client IS NOT NULL, 'graffiti', inferred_client IS NOT NULL, 'inferred', 'none') AS client_source
FROM resolved
-- Resolve every slot on the initiator, where the GLOBAL joins see every shard's graffiti.
SETTINGS parallel_distributed_insert_select = 0, join_use_nulls = 1
