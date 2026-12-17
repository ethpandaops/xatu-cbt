---
table: int_etherfi_liquifier_deposit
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
-- ether.fi's Liquifier emits Liquified(address _user, uint256 _toEEthAmount, address _fromToken, bool _isRestaked)
-- when it takes another staking token, such as stETH, and mints eETH for it through the liquidity pool.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    concat('0x', substring(assumeNotNull(l.data), 27, 40)) AS account,
    reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(l.data), 67, 64)))) AS eeth_amount_wei,
    concat('0x', substring(assumeNotNull(l.data), 155, 40)) AS from_token,
    substring(assumeNotNull(l.data), 195, 64) != repeat('0', 64) AS is_restaked,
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
    AND l.address = {{ if eq .env.NETWORK "mainnet" }}'0x9ffdf407cde9a93c47611799da23924af3ef764f'{{ else }}''{{ end }}
    AND l.topic0 = '0x2c19962a366d611900b92f328f12302cf959ee57063a989a1869fc342220ed50'
    AND length(l.data) = 258;
