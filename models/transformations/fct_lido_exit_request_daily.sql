---
table: fct_lido_exit_request_daily
type: scheduled
schedule: "@every 1h"
tags:
  - daily
  - lido
dependencies:
  - "{{transformation}}.int_lido_exit_request"
  - "{{transformation}}.fct_lido_validator_exit"
---
-- Module and operator come from Lido's exit requests, so exits Lido never requested are left out.
-- A validator is open from the day of its first request until the day its exit started.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
requests AS (
    SELECT toDate(event_date_time) AS day, staking_module_id, node_operator_id, toUInt32(count()) AS exit_requests
    FROM {{ index .dep "{{transformation}}" "int_lido_exit_request" "helpers" "from" }} FINAL
    GROUP BY day, staking_module_id, node_operator_id
),
validators AS (
    SELECT
        assumeNotNull(staking_module_id) AS staking_module_id,
        assumeNotNull(node_operator_id) AS node_operator_id,
        assumeNotNull(first_request_date_time) AS requested,
        exit_slot_start_date_time AS exited,
        request_to_exit_seconds
    FROM {{ index .dep "{{transformation}}" "fct_lido_validator_exit" "helpers" "from" }} FINAL
    WHERE request_count > 0
),
exits AS (
    SELECT
        toDate(assumeNotNull(exited)) AS day,
        staking_module_id,
        node_operator_id,
        toUInt32(count()) AS exits,
        quantileExactIf(0.5)(assumeNotNull(request_to_exit_seconds), request_to_exit_seconds IS NOT NULL) AS p50,
        maxIf(assumeNotNull(request_to_exit_seconds), request_to_exit_seconds IS NOT NULL) AS max_seconds,
        countIf(request_to_exit_seconds IS NOT NULL) AS timed
    FROM validators
    WHERE exited IS NOT NULL
    GROUP BY day, staking_module_id, node_operator_id
),
open AS (
    SELECT day, staking_module_id, node_operator_id, toUInt32(count()) AS open_requests
    FROM (
        SELECT
            staking_module_id,
            node_operator_id,
            toDate(arrayJoin(range(
                toUInt32(toDate(requested)),
                if(exited IS NULL, toUInt32(today()) + 1, toUInt32(toDate(assumeNotNull(exited))))
            ))) AS day
        FROM validators
    )
    GROUP BY day, staking_module_id, node_operator_id
),
keys AS (
    SELECT day, staking_module_id, node_operator_id FROM requests
    UNION DISTINCT
    SELECT day, staking_module_id, node_operator_id FROM exits
    UNION DISTINCT
    SELECT day, staking_module_id, node_operator_id FROM open
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    k.day AS day_start_date,
    k.staking_module_id AS staking_module_id,
    k.node_operator_id AS node_operator_id,
    ifNull(r.exit_requests, 0) AS exit_requests,
    ifNull(e.exits, 0) AS exits,
    ifNull(o.open_requests, 0) AS open_requests,
    if(ifNull(e.timed, 0) = 0, NULL, toInt64(e.p50)) AS request_to_exit_seconds_p50,
    if(ifNull(e.timed, 0) = 0, NULL, e.max_seconds) AS request_to_exit_seconds_max
FROM keys AS k
GLOBAL LEFT JOIN requests AS r ON r.day = k.day AND r.staking_module_id = k.staking_module_id AND r.node_operator_id = k.node_operator_id
GLOBAL LEFT JOIN exits AS e ON e.day = k.day AND e.staking_module_id = k.staking_module_id AND e.node_operator_id = k.node_operator_id
GLOBAL LEFT JOIN open AS o ON o.day = k.day AND o.staking_module_id = k.staking_module_id AND o.node_operator_id = k.node_operator_id
SETTINGS join_use_nulls = 1;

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
