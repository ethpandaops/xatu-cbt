---
table: int_etherfi_exchange_rate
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
  - etherfi
  - staking
dependencies:
  - "{{external}}.canonical_execution_logs"
  - "{{external}}.canonical_execution_block"
---
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(l.data), 3, 64)))) AS total_pooled_ether_wei,
    reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(l.data), 67, 64)))) AS total_shares,
    if(total_shares = 0, 0, toFloat64(total_pooled_ether_wei) / toFloat64(total_shares)) AS share_rate,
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
    AND l.address = '0x308861a430be4cce5502d0a12724771fc6daf216'
    AND l.topic0 = '0x11c6bf55864ff83827df712625d7a80e5583eef0264921025e7cd22003a21511'
    AND l.data IS NOT NULL;
