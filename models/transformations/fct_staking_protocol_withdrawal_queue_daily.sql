---
table: fct_staking_protocol_withdrawal_queue_daily
type: scheduled
schedule: "@every 1h"
tags:
  - daily
  - staking
dependencies:
  - "{{transformation}}.fct_staking_protocol_withdrawal_request"
---
-- Each queue has a row for every day from its first request to the day of its protocol's latest event, so its
-- rows stop where the protocol's source does even when the queue itself is quiet. A request is open from the
-- moment it is made until it is finalized, or until it is cancelled, invalidated or seized first.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
requests AS (
    SELECT protocol, queue, token, requested_amount_wei, requested_date_time, finalized_date_time,
           claimed_date_time, claimed_eth_wei, closed_date_time
    FROM {{ index .dep "{{transformation}}" "fct_staking_protocol_withdrawal_request" "helpers" "from" }} FINAL
),
last_days AS (
    SELECT
        protocol,
        toDate(max(greatest(
            requested_date_time,
            ifNull(finalized_date_time, requested_date_time),
            ifNull(claimed_date_time, requested_date_time),
            ifNull(closed_date_time, requested_date_time)
        ))) AS last_day
    FROM requests
    GROUP BY protocol
),
days AS (
    SELECT q.protocol AS protocol, q.queue AS queue, q.token AS token,
           toDate(arrayJoin(range(toUInt32(toDate(q.first_request)), toUInt32(l.last_day) + 1))) AS day
    FROM (SELECT protocol, queue, token, min(requested_date_time) AS first_request FROM requests GROUP BY protocol, queue, token) AS q
    GLOBAL INNER JOIN last_days AS l ON l.protocol = q.protocol
),
made AS (
    SELECT protocol, queue, token, toDate(requested_date_time) AS day,
           toUInt32(count()) AS requests, sum(requested_amount_wei) AS requested_amount_wei
    FROM requests GROUP BY protocol, queue, token, day
),
finalized AS (
    SELECT protocol, queue, token, toDate(assumeNotNull(finalized_date_time)) AS day,
           toUInt32(count()) AS finalized, sum(requested_amount_wei) AS finalized_amount_wei,
           quantileExact(0.5)(toInt64(assumeNotNull(finalized_date_time)) - toInt64(requested_date_time)) AS wait_p50
    FROM requests WHERE finalized_date_time IS NOT NULL
    GROUP BY protocol, queue, token, day
),
claimed AS (
    SELECT protocol, queue, token, toDate(assumeNotNull(claimed_date_time)) AS day,
           toUInt32(count()) AS claimed, sum(assumeNotNull(claimed_eth_wei)) AS claimed_eth_wei
    FROM requests WHERE claimed_date_time IS NOT NULL
    GROUP BY protocol, queue, token, day
),
open AS (
    SELECT protocol, queue, token, day,
           toUInt32(count()) AS open_requests, sum(requested_amount_wei) AS open_amount_wei,
           min(requested_date_time) AS oldest_open_request_date_time
    FROM (
        SELECT
            r.protocol AS protocol, r.queue AS queue, r.token AS token,
            r.requested_amount_wei AS requested_amount_wei, r.requested_date_time AS requested_date_time,
            toDate(arrayJoin(range(
                toUInt32(toDate(r.requested_date_time)),
                if(r.closed_date_time IS NULL, toUInt32(l.last_day) + 1, toUInt32(toDate(assumeNotNull(r.closed_date_time))))
            ))) AS day
        FROM requests AS r
        GLOBAL INNER JOIN last_days AS l ON l.protocol = r.protocol
    )
    GROUP BY protocol, queue, token, day
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    d.day AS day_start_date,
    d.protocol AS protocol,
    d.queue AS queue,
    d.token AS token,
    ifNull(m.requests, 0) AS requests,
    ifNull(m.requested_amount_wei, toUInt256(0)) AS requested_amount_wei,
    ifNull(f.finalized, 0) AS finalized,
    ifNull(f.finalized_amount_wei, toUInt256(0)) AS finalized_amount_wei,
    ifNull(c.claimed, 0) AS claimed,
    ifNull(c.claimed_eth_wei, toUInt256(0)) AS claimed_eth_wei,
    ifNull(o.open_requests, 0) AS open_requests,
    ifNull(o.open_amount_wei, toUInt256(0)) AS open_amount_wei,
    o.oldest_open_request_date_time AS oldest_open_request_date_time,
    if(f.wait_p50 IS NULL, NULL, toInt64(f.wait_p50)) AS finalize_wait_seconds_p50
FROM days AS d
GLOBAL LEFT JOIN made AS m ON m.protocol = d.protocol AND m.queue = d.queue AND m.token = d.token AND m.day = d.day
GLOBAL LEFT JOIN finalized AS f ON f.protocol = d.protocol AND f.queue = d.queue AND f.token = d.token AND f.day = d.day
GLOBAL LEFT JOIN claimed AS c ON c.protocol = d.protocol AND c.queue = d.queue AND c.token = d.token AND c.day = d.day
GLOBAL LEFT JOIN open AS o ON o.protocol = d.protocol AND o.queue = d.queue AND o.token = d.token AND o.day = d.day
SETTINGS join_use_nulls = 1;

DELETE FROM
  `{{ .self.database }}`.`{{ .self.table }}{{ if .clickhouse.cluster }}{{ .clickhouse.local_suffix }}{{ end }}`
{{ if .clickhouse.cluster }}
  ON CLUSTER '{{ .clickhouse.cluster }}'
{{ end }}
WHERE updated_date_time < fromUnixTimestamp({{ .task.start }})
{{ if .clickhouse.cluster }}
-- Finish the ON CLUSTER task without waiting for every replica, so a replica that is down can't leave it stuck in the DDL queue
SETTINGS lightweight_deletes_sync = 0
{{ end }};
