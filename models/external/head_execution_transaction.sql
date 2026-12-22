---
table: head_execution_transaction
cache:
  incremental_scan_interval: 5s
  full_scan_interval: 24h
interval:
  type: block
lag: 2
---
-- Two collectors write every block, seconds apart, and each sends a block's transactions, receipts and logs
-- before its header. Two blocks of lag lets both copies land before a model reads the block.
SELECT
    {{ if .cache.is_incremental_scan }}
      '{{ .cache.previous_min }}' as min,
    {{ else }}
      min(block_number) as min,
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
