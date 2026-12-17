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
  - "{{transformation}}.int_layerzero_packet_inbound_event"
---
-- LayerZero packets arriving on Ethereum per day (UTC) and source endpoint ID,
-- from the endpoint's events of that day:
--   committed_count         packets the endpoint committed, once the DVNs the
--                           receiving app requires had verified them
--   delivered_count         packets the endpoint marked delivered
--   lz_receive_alert_count  LzReceiveAlert events with the committed payload
--
-- Anyone can send an alert, so only those carrying the payload the endpoint
-- committed for the packet count. Each run rewrites every day its blocks touch,
-- reading the blocks of those days up to 20,000 blocks either side of its range,
-- so the ReplacingMergeTree keeps the most complete row of each day.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
days AS (
    SELECT DISTINCT toDate(block_date_time) AS day
    FROM {{ index .dep "{{transformation}}" "int_layerzero_packet_inbound_event" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
),
events AS (
    SELECT
        toDate(block_date_time) AS day,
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
-- The payload each alerted packet was committed with, at any time.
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
            SELECT receiver, src_eid, sender, nonce FROM events WHERE event_name = 'lz_receive_alert'
        )
    GROUP BY receiver, src_eid, sender, nonce
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    e.day AS day_start_date,
    e.src_eid AS src_eid,
    toUInt32(uniqExactIf((e.receiver, e.sender, e.nonce), e.event_name = 'packet_verified')) AS committed_count,
    toUInt32(uniqExactIf((e.receiver, e.sender, e.nonce), e.event_name = 'packet_delivered')) AS delivered_count,
    toUInt32(countIf(e.event_name = 'lz_receive_alert' AND e.payload_hash = c.committed_payload_hash)) AS lz_receive_alert_count
FROM events AS e
GLOBAL LEFT JOIN commits AS c
    ON c.receiver = e.receiver AND c.src_eid = e.src_eid AND c.sender = e.sender AND c.nonce = e.nonce
GROUP BY e.day, e.src_eid
SETTINGS join_use_nulls = 1
