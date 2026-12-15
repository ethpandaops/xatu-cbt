---
table: fct_block_arrival_by_node
type: incremental
interval:
  type: slot
  max: 384
schedules:
  forwardfill: "@every 30s"
  backfill: "@every 1m"
tags:
  - slot
  - block
  - payload
  - data_column
  - networking
dependencies:
  - - "{{external}}.libp2p_gossipsub_beacon_block"
    - "{{external}}.libp2p_gossipsub_execution_payload_envelope"
    - "{{external}}.libp2p_gossipsub_data_column_sidecar"
    - "{{external}}.beacon_api_eth_v1_events_block_gossip"
    - "{{external}}.beacon_api_eth_v1_events_execution_payload_gossip"
    - "{{external}}.beacon_api_eth_v1_events_data_column_sidecar"
    - "{{external}}.beacon_api_eth_v1_events_execution_payload_available"
---
-- Keep observations of competing roots and unmatched messages. A sentry receiving
-- a message on the wire and a beacon node emitting an event are different clocks.
-- Column times describe full sidecars only. Collapse repeat sightings per column
-- before taking the last first-seen time. This does not assert custody completion.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH events AS (
    SELECT slot, slot_start_date_time, epoch, epoch_start_date_time, meta_client_name,
           'gossipsub' AS source, 'block' AS kind, toStringCutToZero(block) AS observed_root,
           toUInt64(0) AS idx, toInt64(propagation_slot_start_diff) AS ms
    FROM {{ index .dep "{{external}}" "libp2p_gossipsub_beacon_block" "helpers" "from" }} FINAL
    WHERE meta_network_name = '{{ .env.NETWORK }}'
      AND slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
    UNION ALL
    SELECT slot, slot_start_date_time, epoch, epoch_start_date_time, meta_client_name,
           'gossipsub' AS source, 'payload' AS kind, toStringCutToZero(block_root) AS observed_root,
           toUInt64(0) AS idx, toInt64(propagation_slot_start_diff) AS ms
    FROM {{ index .dep "{{external}}" "libp2p_gossipsub_execution_payload_envelope" "helpers" "from" }} FINAL
    WHERE meta_network_name = '{{ .env.NETWORK }}'
      AND slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
    UNION ALL
    SELECT slot, slot_start_date_time, epoch, epoch_start_date_time, meta_client_name,
           'gossipsub' AS source, 'column' AS kind, toStringCutToZero(beacon_block_root) AS observed_root,
           toUInt64(column_index) AS idx, toInt64(propagation_slot_start_diff) AS ms
    FROM {{ index .dep "{{external}}" "libp2p_gossipsub_data_column_sidecar" "helpers" "from" }} FINAL
    WHERE meta_network_name = '{{ .env.NETWORK }}'
      AND slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
    UNION ALL
    SELECT slot, slot_start_date_time, epoch, epoch_start_date_time, meta_client_name,
           'beacon_api' AS source, 'block' AS kind, toStringCutToZero(block) AS observed_root,
           toUInt64(0) AS idx, toInt64(propagation_slot_start_diff) AS ms
    FROM {{ index .dep "{{external}}" "beacon_api_eth_v1_events_block_gossip" "helpers" "from" }} FINAL
    WHERE meta_network_name = '{{ .env.NETWORK }}'
      AND slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
    UNION ALL
    SELECT slot, slot_start_date_time, epoch, epoch_start_date_time, meta_client_name,
           'beacon_api' AS source, 'payload' AS kind, toStringCutToZero(block_root) AS observed_root,
           toUInt64(0) AS idx, toInt64(propagation_slot_start_diff) AS ms
    FROM {{ index .dep "{{external}}" "beacon_api_eth_v1_events_execution_payload_gossip" "helpers" "from" }} FINAL
    WHERE meta_network_name = '{{ .env.NETWORK }}'
      AND slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
    UNION ALL
    SELECT slot, slot_start_date_time, epoch, epoch_start_date_time, meta_client_name,
           'beacon_api' AS source, 'column' AS kind, toStringCutToZero(block_root) AS observed_root,
           toUInt64(column_index) AS idx, toInt64(propagation_slot_start_diff) AS ms
    FROM {{ index .dep "{{external}}" "beacon_api_eth_v1_events_data_column_sidecar" "helpers" "from" }} FINAL
    WHERE meta_network_name = '{{ .env.NETWORK }}'
      AND slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
    UNION ALL
    SELECT slot, slot_start_date_time, epoch, epoch_start_date_time, meta_client_name,
           'beacon_api' AS source, 'available' AS kind, toStringCutToZero(block_root) AS observed_root,
           toUInt64(0) AS idx, toInt64(propagation_slot_start_diff) AS ms
    FROM {{ index .dep "{{external}}" "beacon_api_eth_v1_events_execution_payload_available" "helpers" "from" }} FINAL
    WHERE meta_network_name = '{{ .env.NETWORK }}'
      AND slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
),
first_seen AS (
    SELECT slot, slot_start_date_time, epoch, epoch_start_date_time, meta_client_name, source,
           if(startsWith(observed_root, '0x'), observed_root, concat('0x', observed_root)) AS block_root,
           kind, idx, min(ms) AS first_ms
    FROM events
    WHERE observed_root NOT IN ('', '0x')
    GROUP BY slot, slot_start_date_time, epoch, epoch_start_date_time, meta_client_name, source, block_root, kind, idx
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    slot, slot_start_date_time, epoch, epoch_start_date_time, block_root, meta_client_name, source,
    minOrNullIf(first_ms, kind = 'block') AS block_seen_ms,
    minOrNullIf(first_ms, kind = 'payload') AS payload_seen_ms,
    minOrNullIf(first_ms, kind = 'column') AS first_column_seen_ms,
    maxOrNullIf(first_ms, kind = 'column') AS last_column_seen_ms,
    countIf(kind = 'column') AS column_count,
    minOrNullIf(first_ms, kind = 'available') AS payload_available_ms,
    payload_seen_ms - block_seen_ms AS payload_minus_block_ms,
    first_column_seen_ms - block_seen_ms AS first_column_minus_block_ms
FROM first_seen
GROUP BY slot, slot_start_date_time, epoch, epoch_start_date_time, block_root, meta_client_name, source
