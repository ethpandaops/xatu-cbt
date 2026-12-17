---
table: dim_lido_node_operator
type: scheduled
schedule: "@every 1h"
tags:
  - lido
  - staking
dependencies:
  - "{{transformation}}.int_lido_node_operator_event"
---
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    staking_module_id,
    node_operator_id,
    argMax(name, (event_block_number, log_index)) AS name,
    min(event_date_time) AS added_date_time
FROM {{ index .dep "{{transformation}}" "int_lido_node_operator_event" "helpers" "from" }} FINAL
GROUP BY staking_module_id, node_operator_id
-- Merge across shards before inserting, since an operator's events can sit on different shards.
SETTINGS parallel_distributed_insert_select = 0;

DELETE FROM
  `{{ .self.database }}`.`{{ .self.table }}{{ if .clickhouse.cluster }}{{ .clickhouse.local_suffix }}{{ end }}`
{{ if .clickhouse.cluster }}
  ON CLUSTER '{{ .clickhouse.cluster }}'
{{ end }}
WHERE updated_date_time != fromUnixTimestamp({{ .task.start }})
{{ if .clickhouse.cluster }}
-- Finish the ON CLUSTER task without waiting for every replica, so a replica that is down can't leave it stuck in the DDL queue
SETTINGS lightweight_deletes_sync = 0
{{ end }};
