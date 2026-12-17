---
table: fct_lido_validator_exit_order_by_exit_time
type: scheduled
schedule: "@every 1h"
tags:
  - validator
  - lido
dependencies:
  - "{{transformation}}.fct_lido_validator_exit"
---
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    assumeNotNull(exit_slot_start_date_time) AS exit_slot_start_date_time,
    assumeNotNull(staking_module_id) AS staking_module_id,
    assumeNotNull(node_operator_id) AS node_operator_id,
    validator_index,
    status,
    assumeNotNull(first_request_date_time) AS first_request_date_time,
    assumeNotNull(exit_type) AS exit_type,
    request_to_exit_seconds
FROM {{ index .dep "{{transformation}}" "fct_lido_validator_exit" "helpers" "from" }} FINAL
WHERE request_count > 0
    AND exit_slot_start_date_time IS NOT NULL;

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
