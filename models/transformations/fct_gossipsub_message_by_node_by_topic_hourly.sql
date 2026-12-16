---
table: fct_gossipsub_message_by_node_by_topic_hourly
type: incremental
interval:
  type: slot
  max: 25200
schedules:
  forwardfill: "@every 5m"
  backfill: "@every 30s"
tags:
  - hourly
  - gossipsub
  - networking
dependencies:
  # An hour counts only once every trace has reached it, so a trace that lags or
  # starts later doesn't read as zero events at the head or before its first row.
  # History starts with the newest of the three, the reject trace. A gap inside a
  # trace's range still counts as zero, since only its bounds gate the range.
  - "{{external}}.libp2p_deliver_message"
  - "{{external}}.libp2p_duplicate_message"
  - "{{external}}.libp2p_reject_message"
---
-- These independent traces can be sampled. Count recorded remote events and message
-- sizes, not transport bytes. Recount every touched UTC hour so retries replace a bucket.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    toStartOfHour(fromUnixTimestamp({{ .bounds.start }})) AS min_hour,
    toStartOfHour(fromUnixTimestamp({{ .bounds.end }})) + INTERVAL 1 HOUR AS end_hour,
    events AS (
    SELECT event_date_time, meta_client_name, topic_name, topic_fork_digest_value,
           peer_id_unique_key, message_id, message_size, 'delivered' AS kind
    FROM {{ index .dep "{{external}}" "libp2p_deliver_message" "helpers" "from" }} FINAL
    WHERE meta_network_name = '{{ .env.NETWORK }}'
      AND event_date_time >= min_hour AND event_date_time < end_hour
      AND NOT local_delivery
    UNION ALL
    SELECT event_date_time, meta_client_name, topic_name, topic_fork_digest_value,
           peer_id_unique_key, message_id, message_size, 'duplicate' AS kind
    FROM {{ index .dep "{{external}}" "libp2p_duplicate_message" "helpers" "from" }} FINAL
    WHERE meta_network_name = '{{ .env.NETWORK }}'
      AND event_date_time >= min_hour AND event_date_time < end_hour
      AND NOT local_delivery
    UNION ALL
    SELECT event_date_time, meta_client_name, topic_name, topic_fork_digest_value,
           peer_id_unique_key, message_id, message_size, 'rejected' AS kind
    FROM {{ index .dep "{{external}}" "libp2p_reject_message" "helpers" "from" }} FINAL
    WHERE meta_network_name = '{{ .env.NETWORK }}'
      AND event_date_time >= min_hour AND event_date_time < end_hour
      AND NOT local_delivery
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toStartOfHour(event_date_time) AS hour_start_date_time,
    meta_client_name,
    topic_fork_digest_value,
    topic_name,
    countIf(kind = 'delivered') AS delivered_count,
    countIf(kind = 'duplicate') AS duplicate_count,
    countIf(kind = 'rejected') AS rejected_count,
    uniqExactIf(message_id, message_id != '') AS unique_message_count,
    sumIf(message_size, kind = 'delivered') AS delivered_bytes,
    sumIf(message_size, kind = 'duplicate') AS duplicate_bytes,
    sumIf(message_size, kind = 'rejected') AS rejected_bytes,
    uniqExactIf(peer_id_unique_key, peer_id_unique_key != 0) AS unique_peer_count
FROM events
GROUP BY hour_start_date_time, meta_client_name, topic_fork_digest_value, topic_name
