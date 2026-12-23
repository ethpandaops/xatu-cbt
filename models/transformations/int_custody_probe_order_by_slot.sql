---
table: int_custody_probe_order_by_slot
type: incremental
interval:
  type: slot
  max: 50000
schedules:
  forwardfill: "@every 5s"
  backfill: "@every 30s"
tags:
  - slot
  - data_column
  - peerdas
  - custody
  - probe
dependencies:
  - "{{transformation}}.int_custody_probe"
  - "{{transformation}}.dim_block_blob_submitter"
  # Read by the second pass below. Grouped with the probes, so the range never waits for Cannon.
  - - "{{external}}.canonical_beacon_block"
    - "{{transformation}}.int_custody_probe"
---
INSERT INTO
  `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) as updated_date_time,
    probe_date_time,
    slot,
    slot_start_date_time,
    peer_id_unique_key,
    result,
    error,
    column_indices,
    blob_submitters,
    response_time_ms,
    username,
    node_id,
    classification,
    meta_client_version,
    meta_client_implementation,
    meta_client_os,
    meta_client_geo_city,
    meta_client_geo_country,
    meta_client_geo_country_code,
    meta_client_geo_continent_code,
    meta_client_geo_longitude,
    meta_client_geo_latitude,
    meta_client_geo_autonomous_system_number,
    meta_client_geo_autonomous_system_organization,
    meta_peer_implementation,
    meta_peer_version,
    meta_peer_platform,
    meta_peer_geo_city,
    meta_peer_geo_country,
    meta_peer_geo_country_code,
    meta_peer_geo_continent_code,
    meta_peer_geo_longitude,
    meta_peer_geo_latitude,
    meta_peer_geo_autonomous_system_number,
    meta_peer_geo_autonomous_system_organization
FROM {{ index .dep "{{transformation}}" "int_custody_probe" "helpers" "from" }} FINAL
-- Half-open: the next run starts at bounds.end, so a row at exactly bounds.end belongs to it.
WHERE
    probe_date_time >= fromUnixTimestamp({{ .bounds.start }})
    AND probe_date_time < fromUnixTimestamp({{ .bounds.end }})
-- Copy each shard to the same shard here. Every stored row was placed that way, so a reprocessed row must be too.
SETTINGS parallel_distributed_insert_select = 2;
{{- /* Every 5 minutes of probe time, on runs within an hour of now, so a backfill never does it */ -}}
{{- if and (ne (div .bounds.start 300) (div .bounds.end 300)) (gt .bounds.end (sub .task.start 3600)) }}
-- A probe is written within seconds, but Cannon delivers its slot's block about 15 minutes after the slot, and days
-- after it when Cannon was down. A probe that ran before that has no blob submitters. This second pass rewrites the
-- probes of blocks whose submitters came in during the last day, here and in int_custody_probe. It only writes rows
-- that don't name one submitter per blob of the block, so a repeated pass writes nothing, and a block whose
-- submitters aren't all in yet waits for a later one.
--
-- Each table is checked against its own rows, so submitters that come in between the two inserts are not lost to the
-- first one. Nodes serve a slot's columns for 4096 epochs (18.2 days), so older slots have no recent probes.
--
-- A rewritten row must go to the shard that holds the old one, or both would be read. Because of the setting above,
-- the rows of both tables are where int_custody_probe's sharding key puts them, whatever this table's own key says.
{{- range $table := list "int_custody_probe" .self.table }}
INSERT INTO FUNCTION
  cluster('{{ $.clickhouse.cluster }}', `{{ $.self.database }}`.`{{ $table }}{{ $.clickhouse.local_suffix }}`, cityHash64(slot, peer_id_unique_key))
WITH
blocks AS (
    SELECT
        slot_start_date_time,
        any(execution_payload_block_number) AS block_number,
        any(intDiv(execution_payload_blob_gas_used, 131072)) AS blob_count
    FROM {{ index $.dep "{{external}}" "canonical_beacon_block" "helpers" "from" }} FINAL
    WHERE
        meta_network_name = '{{ $.env.NETWORK }}'
        AND slot_start_date_time BETWEEN fromUnixTimestamp({{ $.bounds.end }}) - INTERVAL 19 DAY AND fromUnixTimestamp({{ $.bounds.end }})
        AND execution_payload_blob_gas_used > 0
    GROUP BY slot_start_date_time
),

submitters AS (
    SELECT
        block_number,
        arrayFlatten(
            arrayMap(x -> x.2,
                arraySort(x -> x.1,
                    groupArray(tuple(transaction_index, arrayWithConstant(length(versioned_hashes), name)))
                )
            )
        ) AS blob_submitters
    FROM {{ index $.dep "{{transformation}}" "dim_block_blob_submitter" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN (SELECT min(block_number) FROM blocks) AND (SELECT max(block_number) FROM blocks)
    GROUP BY block_number
    HAVING max(updated_date_time) >= fromUnixTimestamp({{ $.bounds.end }}) - INTERVAL 1 DAY
),

named_slots AS (
    SELECT
        b.slot_start_date_time AS slot_start_date_time,
        s.blob_submitters AS blob_submitters
    FROM blocks AS b
    GLOBAL INNER JOIN submitters AS s ON b.block_number = s.block_number
    WHERE length(s.blob_submitters) = b.blob_count
)

SELECT
    p.* REPLACE (
        fromUnixTimestamp({{ $.task.start }}) AS updated_date_time,
        n.blob_submitters AS blob_submitters
    )
FROM `{{ $.self.database }}`.`{{ $table }}` AS p FINAL
GLOBAL INNER JOIN named_slots AS n ON p.slot_start_date_time = n.slot_start_date_time
WHERE
    -- int_custody_probe is sorted by probe time, and no probe is older than its slot.
    p.probe_date_time >= (SELECT minOrNull(slot_start_date_time) FROM named_slots)
    AND p.slot_start_date_time GLOBAL IN (SELECT slot_start_date_time FROM named_slots)
    AND length(p.blob_submitters) != length(n.blob_submitters)
SETTINGS parallel_distributed_insert_select = 0;
{{- end }}
{{- end }}
