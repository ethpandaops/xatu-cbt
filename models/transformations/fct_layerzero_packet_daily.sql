---
table: fct_layerzero_packet_daily
type: incremental
interval:
  type: block
  max: 50000
fill:
  direction: "head"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 5m"
  backfill: "@every 1m"
tags:
  - daily
  - execution
  - bridge
  - layerzero
dependencies:
  - "{{transformation}}.int_layerzero_dvn_verification"
  - "{{transformation}}.int_layerzero_packet_inbound_event"
  - "{{transformation}}.int_layerzero_lz_receive_call"
---
-- LayerZero packets arriving on Ethereum per day (UTC) and source endpoint ID,
-- from the events of that day:
--   verified_count         packets an account verified with the payload the
--                          endpoint committed for them
--   committed_count        packets the endpoint committed
--   delivered_count        packets the endpoint marked delivered
--   failed_attempt_count   reverted lzReceive calls with the committed payload
--   lz_receive_alert_count LzReceiveAlert events with the committed payload
-- p50_verification_to_delivery_seconds is the median, over the packets
-- delivered that day, of the time from the first verification of the committed
-- payload to the delivery.
--
-- Anyone can verify, call lzReceive or send an alert, so only those carrying the
-- payload the endpoint committed for the packet count. Each run rewrites every
-- day its blocks touch, reading the blocks of those days up to 20,000 blocks
-- either side of its range, so the ReplacingMergeTree keeps the most complete
-- row of each day.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
days AS (
    SELECT DISTINCT toDate(block_date_time) AS day
    FROM {{ index .dep "{{transformation}}" "int_layerzero_packet_inbound_event" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
    UNION DISTINCT
    SELECT DISTINCT toDate(block_date_time) AS day
    FROM {{ index .dep "{{transformation}}" "int_layerzero_dvn_verification" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
),
events AS (
    SELECT
        toDate(block_date_time) AS day,
        block_date_time,
        event_name,
        receiver,
        src_eid,
        sender,
        nonce,
        payload_hash
    FROM {{ index .dep "{{transformation}}" "int_layerzero_packet_inbound_event" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN greatest({{ .bounds.start }}, 20000) - 20000 AND {{ .bounds.end }} + 20000
        AND toDate(block_date_time) GLOBAL IN (SELECT day FROM days)
),
verifications AS (
    SELECT
        toDate(block_date_time) AS day,
        receiver,
        src_eid,
        sender,
        nonce,
        payload_hash
    FROM {{ index .dep "{{transformation}}" "int_layerzero_dvn_verification" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN greatest({{ .bounds.start }}, 20000) - 20000 AND {{ .bounds.end }} + 20000
        AND toDate(block_date_time) GLOBAL IN (SELECT day FROM days)
        AND dst_eid = 30101
),
failed_calls AS (
    SELECT
        toDate(block_date_time) AS day,
        src_eid,
        payload_hash
    FROM {{ index .dep "{{transformation}}" "int_layerzero_lz_receive_call" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN greatest({{ .bounds.start }}, 20000) - 20000 AND {{ .bounds.end }} + 20000
        AND toDate(block_date_time) GLOBAL IN (SELECT day FROM days)
        AND NOT succeeded
),
-- The payload each packet with activity in these days was committed with, at
-- any time, keyed by its hash, which includes the guid.
commits AS (
    SELECT
        receiver,
        src_eid,
        sender,
        nonce,
        argMax(payload_hash, (block_number, log_index)) AS committed_payload_hash
    FROM {{ index .dep "{{transformation}}" "int_layerzero_packet_inbound_event" "helpers" "from" }} FINAL
    WHERE event_name = 'packet_verified'
        AND (receiver, src_eid, sender, nonce) GLOBAL IN (
            SELECT receiver, src_eid, sender, nonce FROM events
            UNION DISTINCT
            SELECT receiver, src_eid, sender, nonce FROM verifications
        )
    GROUP BY receiver, src_eid, sender, nonce
),
delivered AS (
    SELECT day, block_date_time, receiver, src_eid, sender, nonce
    FROM events
    WHERE event_name = 'packet_delivered'
),
first_verified AS (
    SELECT
        v.receiver AS receiver,
        v.src_eid AS src_eid,
        v.sender AS sender,
        v.nonce AS nonce,
        min(v.block_date_time) AS first_verified_date_time
    FROM {{ index .dep "{{transformation}}" "int_layerzero_dvn_verification" "helpers" "from" }} AS v FINAL
    GLOBAL INNER JOIN commits AS c
        ON c.receiver = v.receiver AND c.src_eid = v.src_eid AND c.sender = v.sender AND c.nonce = v.nonce
    WHERE (v.receiver, v.src_eid, v.sender, v.nonce) GLOBAL IN (
            SELECT receiver, src_eid, sender, nonce FROM delivered
        )
        AND v.payload_hash = c.committed_payload_hash
    GROUP BY v.receiver, v.src_eid, v.sender, v.nonce
),
counts AS (
    SELECT day, src_eid, count() AS verified, 0 AS committed, 0 AS delivered, 0 AS failed, 0 AS alerts
    FROM (
        SELECT DISTINCT v.day AS day, v.src_eid AS src_eid, v.receiver, v.sender, v.nonce
        FROM verifications AS v
        GLOBAL INNER JOIN commits AS c
            ON c.receiver = v.receiver AND c.src_eid = v.src_eid AND c.sender = v.sender AND c.nonce = v.nonce
        WHERE v.payload_hash = c.committed_payload_hash
    )
    GROUP BY day, src_eid
    UNION ALL
    SELECT day, src_eid, 0, uniqExactIf((receiver, sender, nonce), event_name = 'packet_verified'),
        uniqExactIf((receiver, sender, nonce), event_name = 'packet_delivered'), 0, 0
    FROM events
    GROUP BY day, src_eid
    UNION ALL
    SELECT e.day AS day, e.src_eid AS src_eid, 0, 0, 0, 0, count()
    FROM events AS e
    GLOBAL INNER JOIN commits AS c
        ON c.receiver = e.receiver AND c.src_eid = e.src_eid AND c.sender = e.sender AND c.nonce = e.nonce
    WHERE e.event_name = 'lz_receive_alert' AND e.payload_hash = c.committed_payload_hash
    GROUP BY day, src_eid
    UNION ALL
    SELECT day, src_eid, 0, 0, 0, count(), 0
    FROM failed_calls
    WHERE payload_hash GLOBAL IN (SELECT committed_payload_hash FROM commits)
    GROUP BY day, src_eid
),
latency AS (
    SELECT
        d.day AS day,
        d.src_eid AS src_eid,
        toUInt32(round(quantileExact(0.5)(
            greatest(toInt64(toUnixTimestamp(d.block_date_time)) - toInt64(toUnixTimestamp(f.first_verified_date_time)), 0)
        ))) AS p50_seconds
    FROM delivered AS d
    GLOBAL INNER JOIN first_verified AS f
        ON f.receiver = d.receiver AND f.src_eid = d.src_eid AND f.sender = d.sender AND f.nonce = d.nonce
    GROUP BY day, src_eid
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    c.day AS day_start_date,
    c.src_eid AS src_eid,
    toUInt32(c.verified) AS verified_count,
    toUInt32(c.committed) AS committed_count,
    toUInt32(c.delivered) AS delivered_count,
    toUInt32(c.failed) AS failed_attempt_count,
    toUInt32(c.alerts) AS lz_receive_alert_count,
    l.p50_seconds AS p50_verification_to_delivery_seconds
FROM (
    SELECT day, src_eid, sum(verified) AS verified, sum(committed) AS committed, sum(delivered) AS delivered,
        sum(failed) AS failed, sum(alerts) AS alerts
    FROM counts
    GROUP BY day, src_eid
) AS c
GLOBAL LEFT JOIN latency AS l ON l.day = c.day AND l.src_eid = c.src_eid
SETTINGS join_use_nulls = 1
