---
table: libp2p_gossipsub_partial_data_column_outcome
cache:
  incremental_scan_interval: 5s
  full_scan_interval: 24h
interval:
  type: slot
lag: 12
---
-- Bounded by the wallclock slot, which leads the sort key and is set even when the block slot is unknown.
SELECT
    {{ if .cache.is_incremental_scan }}
      '{{ .cache.previous_min }}' as min,
    {{ else }}
      toUnixTimestamp(min(wallclock_slot_start_date_time)) as min,
    {{ end }}
    toUnixTimestamp(max(wallclock_slot_start_date_time)) as max
FROM {{ .self.helpers.from }}
WHERE
    meta_network_name = '{{ .env.NETWORK }}'

    -- previous_max if incremental scan and is set, otherwise default/env
    {{- $ts := default "0" .env.EXTERNAL_MODEL_MIN_TIMESTAMP -}}
    {{- if .cache.is_incremental_scan -}}
      {{- if .cache.previous_max -}}
        {{- $ts = .cache.previous_max -}}
      {{- end -}}
    {{- end }}
    {{- if ne (toString $ts) "0" }}
    AND wallclock_slot_start_date_time >= fromUnixTimestamp({{ $ts }})
    {{- end }}
    {{- if .cache.is_incremental_scan }}
      AND wallclock_slot_start_date_time <= fromUnixTimestamp({{ $ts }}) + {{ default "100000" .env.EXTERNAL_MODEL_SCAN_SIZE_TIMESTAMP }}
    {{- end }}
