---
table: fct_finalized_checkpoint_agreement
type: incremental
interval:
  type: slot
  max: 50000
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 30s"
tags:
  - epoch
  - finality
dependencies:
  - "{{transformation}}.int_finalized_checkpoint_by_node"
---
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    epoch,
    epoch_start_date_time,
    argMax(reported_root, (root_node_count, reported_root)) AS block_root,
    uniqExact(meta_client_name) AS node_count,
    max(root_node_count) AS block_root_node_count,
    uniqExact(reported_root) AS block_root_count,
    CAST(uniqExactMap(map(meta_consensus_implementation, meta_client_name)), 'Map(String, UInt32)') AS node_count_by_implementation,
    min(first_event_date_time) AS first_event_date_time
FROM (
    SELECT
        epoch,
        epoch_start_date_time,
        block_root AS reported_root,
        meta_client_name,
        meta_consensus_implementation,
        first_event_date_time,
        uniqExact(meta_client_name) OVER (PARTITION BY epoch_start_date_time, reported_root) AS root_node_count
    FROM {{ index .dep "{{transformation}}" "int_finalized_checkpoint_by_node" "helpers" "from" }} FINAL
    WHERE epoch_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
)
GROUP BY epoch, epoch_start_date_time
SETTINGS parallel_distributed_insert_select = 0
