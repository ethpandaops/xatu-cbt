---
table: fct_staking_protocol_rate_daily
type: scheduled
schedule: "@every 1h"
tags:
  - daily
  - staking
dependencies:
  - "{{transformation}}.fct_staking_protocol_rate_update"
---
-- Each protocol has a row for every day from its first rate update to the day of the latest update of any
-- protocol, so the rows stop where the sources do without cutting off a protocol that has not reported yet that
-- day. A row holds the latest rate at the end of the day, the last log when several share a block. APR over n
-- days compares the update in effect at the end of the day with the one in effect n days earlier, annualised
-- over the time between those updates, so a late or missed update does not dip and spike it.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
updates AS (
    SELECT
        protocol,
        token,
        event_date_time,
        argMax(share_rate, (event_block_number, log_index)) AS share_rate,
        argMax(total_pooled_ether_wei, (event_block_number, log_index)) AS total_pooled_ether_wei,
        argMax(total_shares, (event_block_number, log_index)) AS total_shares
    FROM {{ index .dep "{{transformation}}" "fct_staking_protocol_rate_update" "helpers" "from" }} FINAL
    GROUP BY protocol, token, event_date_time
),
days AS (
    SELECT protocol, token, toDate(arrayJoin(range(toUInt32(toDate(first_update)), toUInt32(last_day) + 1))) AS day
    FROM (
        SELECT protocol, token, min(event_date_time) AS first_update, toDate((SELECT max(event_date_time) FROM updates)) AS last_day
        FROM updates
        GROUP BY protocol, token
    )
),
day_end AS (
    SELECT
        d.protocol AS protocol,
        d.token AS token,
        d.day AS day,
        u.share_rate AS share_rate,
        u.event_date_time AS last_update_date_time,
        u.total_pooled_ether_wei AS total_pooled_ether_wei,
        u.total_shares AS total_shares
    FROM (SELECT *, toDateTime(day) + INTERVAL 86399 SECOND AS day_end_time FROM days) AS d
    GLOBAL ASOF INNER JOIN updates AS u
        ON u.protocol = d.protocol AND u.token = d.token AND u.event_date_time <= d.day_end_time
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    day AS day_start_date,
    protocol,
    token,
    share_rate,
    last_update_date_time,
    total_pooled_ether_wei,
    total_shares,
    if(
        rate_7d_ago > 0 AND last_update_date_time > update_7d_ago,
        (share_rate / rate_7d_ago - 1) * 31536000 / toFloat64(toInt64(last_update_date_time) - toInt64(update_7d_ago)),
        NULL
    ) AS apr_7d,
    if(
        rate_30d_ago > 0 AND last_update_date_time > update_30d_ago,
        (share_rate / rate_30d_ago - 1) * 31536000 / toFloat64(toInt64(last_update_date_time) - toInt64(update_30d_ago)),
        NULL
    ) AS apr_30d
FROM (
    SELECT
        *,
        lagInFrame(share_rate, 7, 0) OVER w AS rate_7d_ago,
        lagInFrame(share_rate, 30, 0) OVER w AS rate_30d_ago,
        lagInFrame(last_update_date_time, 7, toDateTime(0)) OVER w AS update_7d_ago,
        lagInFrame(last_update_date_time, 30, toDateTime(0)) OVER w AS update_30d_ago
    FROM day_end
    WINDOW w AS (PARTITION BY protocol, token ORDER BY day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
);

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
