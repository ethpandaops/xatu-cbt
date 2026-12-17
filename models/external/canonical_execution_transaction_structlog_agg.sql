---
table: canonical_execution_transaction_structlog_agg
cache:
  incremental_scan_interval: 1m
  full_scan_interval: 24h
interval:
  type: block
lag: 64
---
-- execution-processor writes a block's rows transaction by transaction and can
-- finish a block up to its maxPendingBlockRange (1,000) blocks after later ones,
-- so max stays below the oldest block it still marks incomplete. Only blocks
-- within its gap detection lookback (5,000) of its newest block count: it no
-- longer repairs older ones, and mainnet keeps old incomplete backfill blocks.
{{- $state := .self.helpers.from | replace (printf "`%s`.`%s" .self.database .self.table) "`admin`.`execution_block" }}
SELECT
  {{ if .cache.is_incremental_scan }}
  greatest({{ .cache.previous_min }}, {{ default "0" .env.STRUCTLOG_AGG_MIN_BLOCK }}) as min,
  {{ else }}
  greatest(min(block_number), {{ default "0" .env.STRUCTLOG_AGG_MIN_BLOCK }}) as min,
  {{ end }}
    toUInt64(least(
      max(block_number),
      ifNull(
        (
          SELECT minOrNull(block_number)
          FROM {{ $state }} FINAL
          WHERE meta_network_name = '{{ .env.NETWORK }}'
            AND processor = 'transaction_structlog_agg'
            AND complete = 0
            AND block_number >= (
              SELECT max(block_number) - 5000
              FROM {{ $state }}
              WHERE meta_network_name = '{{ .env.NETWORK }}'
                AND processor = 'transaction_structlog_agg'
            )
        ),
        max(block_number) + 1
      ) - 1
    )) as max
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
