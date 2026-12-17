---
table: int_cbeth_exchange_rate
type: incremental
interval:
  type: block
  max: 50000
fill:
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 30s"
tags:
  - execution
  - cbeth
  - staking
dependencies:
  - "{{external}}.canonical_execution_logs"
  - "{{external}}.canonical_execution_block"
---
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    lower(concat('0x', substring(l.topic1, 27))) AS oracle,
    reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(l.data), 3, 64)))) AS exchange_rate_wei,
    toFloat64(exchange_rate_wei) / 1e18 AS share_rate,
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
    AND l.address = '0xbe9895146f7af43049ca1c1ae358b0541ea49704'
    AND l.topic0 = '0x0b4e9390054347e2a16d95fd8376311b0d2deedecba526e9742bcaa40b059f0b'
    AND l.topic1 IS NOT NULL;
