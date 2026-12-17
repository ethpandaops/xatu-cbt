---
table: fct_lido_withdrawal_queue_daily
type: scheduled
schedule: "@every 1h"
tags:
  - daily
  - lido
dependencies:
  - "{{transformation}}.int_lido_withdrawal_queue_event"
---
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
events AS (
    SELECT event_name, request_id_from, request_id_to, steth_amount_wei, eth_amount_wei, toDate(event_date_time) AS day
    FROM {{ index .dep "{{transformation}}" "int_lido_withdrawal_queue_event" "helpers" "from" }} FINAL
),
requested AS (
    SELECT
        request_id_from AS request_id,
        sum(steth_amount_wei) OVER (ORDER BY request_id_from ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cumulative_steth_wei
    FROM events
    WHERE event_name = 'requested'
),
per_day AS (
    SELECT
        day,
        toUInt32(countIf(event_name = 'requested')) AS requests,
        sumIf(steth_amount_wei, event_name = 'requested') AS steth_requested_wei,
        toUInt32(sumIf(request_id_to - request_id_from + 1, event_name = 'finalized')) AS finalized_requests,
        sumIf(eth_amount_wei, event_name = 'finalized') AS eth_finalized_wei,
        toUInt32(countIf(event_name = 'claimed')) AS claims,
        sumIf(eth_amount_wei, event_name = 'claimed') AS eth_claimed_wei,
        maxIf(request_id_to, event_name = 'requested') AS max_requested_id,
        maxIf(request_id_to, event_name = 'finalized') AS max_finalized_id
    FROM events
    GROUP BY day
),
days AS (
    SELECT toDate(arrayJoin(range(first_day, toUInt32(today()) + 1))) AS day
    FROM (SELECT toUInt32(min(day)) AS first_day, count() AS day_count FROM per_day)
    WHERE day_count > 0
),
filled AS (
    SELECT
        d.day AS day,
        p.requests,
        p.steth_requested_wei,
        p.finalized_requests,
        p.eth_finalized_wei,
        p.claims,
        p.eth_claimed_wei,
        max(p.max_requested_id) OVER (ORDER BY d.day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS last_request_id,
        max(p.max_finalized_id) OVER (ORDER BY d.day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS last_finalized_request_id
    FROM days AS d
    GLOBAL LEFT JOIN per_day AS p ON d.day = p.day
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    f.day AS day_start_date,
    f.requests,
    f.steth_requested_wei,
    f.finalized_requests,
    f.eth_finalized_wei,
    f.claims,
    f.eth_claimed_wei,
    f.last_request_id,
    f.last_finalized_request_id,
    f.last_request_id - least(f.last_finalized_request_id, f.last_request_id) AS unfinalized_requests,
    if(rq.cumulative_steth_wei > fz.cumulative_steth_wei, rq.cumulative_steth_wei - fz.cumulative_steth_wei, toUInt256(0)) AS unfinalized_steth_wei
FROM filled AS f
GLOBAL LEFT JOIN requested AS rq ON f.last_request_id = rq.request_id
GLOBAL LEFT JOIN requested AS fz ON f.last_finalized_request_id = fz.request_id
SETTINGS join_use_nulls = 0;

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
