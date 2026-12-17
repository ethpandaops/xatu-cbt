---
table: int_rocketpool_reth_event
type: incremental
interval:
  type: block
  max: 50000
limits:
  min: 13330000
fill:
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 30s"
tags:
  - execution
  - rocketpool
dependencies:
  - "{{external}}.canonical_execution_logs"
  - "{{external}}.canonical_execution_block"
---
-- The rETH token emits TokensMinted(address indexed to, uint256 amount, uint256 ethAmount, uint256 time) when
-- the deposit pool mints rETH for deposited ETH, and TokensBurned(address indexed from, uint256 amount,
-- uint256 ethAmount, uint256 time) when rETH is burned for ETH. Other tokens emit the same events.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    if(l.topic0 = '0x6155cfd0fd028b0ca77e8495a60cbe563e8bce8611f0aad6fedbdaafc05d44a2', 'minted', 'burned') AS event_name,
    lower(concat('0x', substring(assumeNotNull(l.topic1), 27))) AS account,
    reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(l.data), 3, 64)))) AS reth_amount_wei,
    reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(l.data), 67, 64)))) AS eth_amount_wei,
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
    AND l.address = {{ if eq .env.NETWORK "mainnet" }}'0xae78736cd615f374d3085123a210448e74fc6393'{{ else }}''{{ end }}
    AND l.topic0 IN (
        '0x6155cfd0fd028b0ca77e8495a60cbe563e8bce8611f0aad6fedbdaafc05d44a2',
        '0x19783b34589160c168487dc7f9c51ae0bcefe67a47d6708fba90f6ce0366d3d1'
    )
    AND l.topic1 IS NOT NULL
    AND length(l.data) = 194;
