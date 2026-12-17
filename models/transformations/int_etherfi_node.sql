---
table: int_etherfi_node
type: incremental
interval:
  type: block
  max: 50000
limits:
  min: 17100000
fill:
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 30s"
tags:
  - execution
  - etherfi
  - staking
dependencies:
  - "{{external}}.canonical_execution_logs"
  - "{{external}}.canonical_execution_block"
---
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    lower(concat('0x', multiIf(
        l.topic0 = '0x86e0466dd60d91baa207b29754278f3565c959d5b0c619a80e7ecb7e4351f401', substring(assumeNotNull(l.data), 91, 40),
        l.topic0 = '0x71055523e548abbe2e8f8cf6ae548d26ec4e36ea7d62caecfe259670393e27a7', substring(assumeNotNull(l.topic3), 27),
        l.topic0 = '0x1a61f990373064e9c18b5f83af4cc59b932ffec1f8034b0aa496c7d896ec8888', substring(assumeNotNull(l.topic1), 27),
        substring(assumeNotNull(l.topic2), 27)
    ))) AS node_address,
    multiIf(
        l.topic0 IN ('0x86e0466dd60d91baa207b29754278f3565c959d5b0c619a80e7ecb7e4351f401', '0x71055523e548abbe2e8f8cf6ae548d26ec4e36ea7d62caecfe259670393e27a7'), 'stake_deposit',
        l.topic0 = '0x1a61f990373064e9c18b5f83af4cc59b932ffec1f8034b0aa496c7d896ec8888', 'node_deployed',
        l.topic0 = '0x145257af791e94a9baa6d143d80bb91506202de6e8b49814e221785063248a1b', 'validator_created',
        'pubkey_linked'
    ) AS event_name,
    l.block_number AS event_block_number,
    b.block_date_time AS event_date_time,
    l.transaction_hash,
    l.log_index
FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} AS l FINAL
GLOBAL INNER JOIN
(
    SELECT block_number, block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
) AS b ON l.block_number = b.block_number
WHERE l.block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
    AND l.meta_network_name = '{{ .env.NETWORK }}'
    AND (
        (l.address = {{ if eq .env.NETWORK "mainnet" }}'0x25e821b7197b146f7713c3b89b6a4d83516b912d'{{ else }}''{{ end }} AND (
            (l.topic0 = '0x86e0466dd60d91baa207b29754278f3565c959d5b0c619a80e7ecb7e4351f401' AND l.data IS NOT NULL)
            OR (l.topic0 = '0x71055523e548abbe2e8f8cf6ae548d26ec4e36ea7d62caecfe259670393e27a7' AND l.topic3 IS NOT NULL)
            OR (l.topic0 = '0x1a61f990373064e9c18b5f83af4cc59b932ffec1f8034b0aa496c7d896ec8888' AND l.topic1 IS NOT NULL)
            OR (l.topic0 = '0x145257af791e94a9baa6d143d80bb91506202de6e8b49814e221785063248a1b' AND l.topic2 IS NOT NULL)
        ))
        OR (l.address = {{ if eq .env.NETWORK "mainnet" }}'0x8b71140ad2e5d1e7018d2a7f8a288bd3cd38916f'{{ else }}''{{ end }}
            AND l.topic0 = '0x5e525a525cf73653f769c8305dc71a68b85b0e62e3cc5258fe187ff9fd3e5cb9'
            AND l.topic2 IS NOT NULL)
    );
