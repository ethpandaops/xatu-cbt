---
table: fct_block_first_seen_at_epoch_start
type: incremental
interval:
  type: slot
  max: 604800
schedules:
  forwardfill: "@every 5m"
  backfill: "@every 30s"
tags:
  - slot
  - block
  - entity
dependencies:
  - "{{transformation}}.fct_block_first_seen_by_node"
  - "{{transformation}}.fct_block_proposer"
  - "{{transformation}}.fct_block_proposer_by_entity"
---
-- A block's time is the median across beacon nodes whose first event for it was block_gossip, as in
-- fct_block_first_seen_by_slot_in_epoch_daily, rounded to a whole millisecond so that it falls in the same
-- bucket here as in fct_block_first_seen_histogram_by_slot_in_epoch_daily.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    block_first_seen AS (
        SELECT
            block_root,
            uniqExact(meta_client_name) AS node_count,
            toUInt32(round(quantile(0.5)(seen_slot_start_diff))) AS seen_ms
        FROM {{ index .dep "{{transformation}}" "fct_block_first_seen_by_node" "helpers" "from" }} FINAL
        WHERE slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
          AND slot % 32 = 0
          AND source = 'beacon_api_eth_v1_events_block_gossip'
        GROUP BY block_root
    ),
    proposals AS (
        SELECT slot, slot_start_date_time, epoch, epoch_start_date_time, block_root, proposer_validator_index, `status`
        FROM {{ index .dep "{{transformation}}" "fct_block_proposer" "helpers" "from" }} FINAL
        WHERE slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
          AND slot % 32 = 0
          AND `status` IN ('canonical', 'orphaned')
    ),
    attribution AS (
        SELECT slot, operator_organisation
        FROM {{ index .dep "{{transformation}}" "fct_block_proposer_by_entity" "helpers" "from" }} FINAL
        WHERE slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
          AND slot % 32 = 0
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    p.slot AS slot,
    p.slot_start_date_time AS slot_start_date_time,
    p.epoch AS epoch,
    p.epoch_start_date_time AS epoch_start_date_time,
    p.block_root AS block_root,
    p.proposer_validator_index AS proposer_validator_index,
    ifNull(a.operator_organisation, 'unknown') AS operator_organisation,
    p.`status` AS proposal_status,
    toUInt32(f.node_count) AS node_count,
    f.seen_ms AS first_seen_p50_ms
FROM proposals AS p
GLOBAL INNER JOIN block_first_seen AS f ON p.block_root = f.block_root
GLOBAL LEFT JOIN attribution AS a ON p.slot = a.slot
SETTINGS join_use_nulls = 1
