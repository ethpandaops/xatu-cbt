---
table: canonical_execution_contracts
cache:
  incremental_scan_interval: 1m
  full_scan_interval: 24h
interval:
  type: block
lag: 384
---
-- Contracts are sparse, so the first row is the first contract creation, not where the table starts covering blocks.
-- CBT starts a new transformation at the latest start among its dependencies, so a first-row start would make every
-- model that reads this table skip the blocks before the first creation.
SELECT
    {{ if .cache.is_incremental_scan }}
      '{{ .cache.previous_min }}' as min,
    {{ else }}
      least(min(block_number), {{ default "0" .env.EXTERNAL_MODEL_MIN_BLOCK }}) as min,
    {{ end }}
    max(block_number) as max
FROM {{ .self.helpers.from }}
WHERE 
    meta_network_name = '{{ .env.NETWORK }}'

    -- previous_max if incremental scan and is set, otherwise default/env
    {{- $bn := default "0" .env.EXTERNAL_MODEL_MIN_BLOCK -}}
    {{- if .cache.is_incremental_scan -}}
      {{- if .cache.previous_max -}}
        {{- $bn = .cache.previous_max -}}
      {{- end -}}
    {{- end }}
    {{- if ne (toString $bn) "0" }}
    AND block_number >= {{ $bn }}
    {{- end }}
    {{- if .cache.is_incremental_scan }}
      AND block_number <= {{ $bn }} + {{ default "10000" .env.EXTERNAL_MODEL_SCAN_SIZE_BLOCK }}
    {{- end }}
