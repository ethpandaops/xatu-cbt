---
table: int_lido_deposit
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
  - lido
dependencies:
  - "{{external}}.canonical_execution_logs"
  - "{{external}}.canonical_execution_block"
---
-- Submitted(address indexed sender, uint256 amount, address referral), emitted by the Lido contract,
-- whose address differs per network, when ETH is staked for stETH.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    lower(concat('0x', substring(assumeNotNull(l.topic1), 27))) AS account,
    reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(l.data), 3, 64)))) AS amount_wei,
    lower(concat('0x', substring(assumeNotNull(l.data), 91, 40))) AS referral,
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
    AND lower(l.address) = {{ if eq .env.NETWORK "mainnet" }}'0xae7ab96520de3a18e5e111b5eaab095312d7fe84'{{ else if eq .env.NETWORK "hoodi" }}'0x3508a952176b3c15387c97be809eaffb1982176a'{{ else }}''{{ end }}
    AND l.topic0 = '0x96a25c8ce0baabc1fdefd93e9ed25d8e092a3332f3aa9a41722b5697231d1d1a'
    AND l.topic1 IS NOT NULL
    AND length(l.data) = 130;
