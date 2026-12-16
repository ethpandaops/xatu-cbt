---
table: fct_block_arrival_by_node
type: incremental
interval:
  type: slot
  max: 3600
fill:
  # A root counts once a second beacon node reports it. Hold the newest minute
  # back so a slow node's event arrives before the root is checked.
  buffer: 60
schedules:
  forwardfill: "@every 30s"
  backfill: "@every 30s"
tags:
  - slot
  - block
  - payload
  - data_column
  - networking
dependencies:
  # Gossip validation events confirm roots and bound the history, so isolated
  # old libp2p observations never set where the backfill starts.
  - "{{external}}.beacon_api_eth_v1_events_block_gossip"
  # Observations, and the import events that can confirm a root. Any of these
  # can lag or stop without holding back the rest.
  - - "{{external}}.beacon_api_eth_v1_events_block"
    - "{{external}}.libp2p_gossipsub_beacon_block"
    - "{{external}}.libp2p_gossipsub_execution_payload_envelope"
    - "{{external}}.libp2p_gossipsub_data_column_sidecar"
    - "{{external}}.beacon_api_eth_v1_events_execution_payload_gossip"
    - "{{external}}.beacon_api_eth_v1_events_data_column_sidecar"
    - "{{external}}.beacon_api_eth_v1_events_execution_payload_available"
---
-- Keep validated competing roots even when an observer missed the block. A sentry receiving
-- a message on the wire and a beacon node emitting an event are different clocks.
-- Column times describe full sidecars only. Collapse repeat sightings per column
-- before taking the last first-seen time. This does not assert custody completion.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
-- As in fct_block_first_seen_by_node, a relay can re-encode a gossip message.
-- Require two distinct beacon nodes across gossip validation and block import.
WITH validated_roots AS (
    SELECT slot, if(startsWith(root, '0x'), root, concat('0x', root)) AS block_root
    FROM (
        SELECT slot, toStringCutToZero(block) AS root, meta_client_name
        FROM {{ index .dep "{{external}}" "beacon_api_eth_v1_events_block_gossip" "helpers" "from" }}
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
        UNION ALL
        SELECT slot, toStringCutToZero(block) AS root, meta_client_name
        FROM {{ index .dep "{{external}}" "beacon_api_eth_v1_events_block" "helpers" "from" }}
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
    )
    GROUP BY slot, block_root
    HAVING uniqExact(meta_client_name) >= 2
),
events AS (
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
GLOBAL INNER JOIN validated_roots USING (slot, block_root)
GROUP BY slot, slot_start_date_time, epoch, epoch_start_date_time, block_root, meta_client_name, source
