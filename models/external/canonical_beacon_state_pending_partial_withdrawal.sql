---
table: canonical_beacon_state_pending_partial_withdrawal
cache:
  incremental_scan_interval: 1m
  full_scan_interval: 24h
interval:
  type: slot
lag: 384
---
-- Pending partial withdrawal queue snapshots are sparse (days can pass without a
-- row), so this table's own min/max cannot tell how far Cannon has processed. An
-- empty queue writes no rows, so canonical_beacon_validators (every validator,
-- every epoch) bounds are used instead.
SELECT
    {{ if .cache.is_incremental_scan }}
      '{{ .cache.previous_min }}' as min,
    {{ else }}
      toUnixTimestamp(min(epoch_start_date_time)) as min,
    {{ end }}
    toUnixTimestamp(max(epoch_start_date_time)) as max
FROM {{ .self.helpers.from | replace (printf "`%s" .self.table) "`canonical_beacon_validators" }}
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
    AND epoch_start_date_time >= fromUnixTimestamp({{ $ts }})
    {{- end }}
    {{- if .cache.is_incremental_scan }}
      AND epoch_start_date_time <= fromUnixTimestamp({{ $ts }}) + {{ default "100000" .env.EXTERNAL_MODEL_SCAN_SIZE_TIMESTAMP }}
    {{- end }}
