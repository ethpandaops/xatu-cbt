---
table: int_lido_staking_module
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
-- StakingModuleAdded(uint256 indexed stakingModuleId, address stakingModule, string name, address createdBy)
-- emitted by the Lido staking router, whose address differs per network.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toUInt32(reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(l.topic1), 3))))) AS staking_module_id,
    lower(concat('0x', substring(assumeNotNull(l.data), 27, 40))) AS module_address,
    unhex(substring(
        assumeNotNull(l.data),
        259,
        2 * toUInt32(reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(l.data), 195, 64)))))
    )) AS name,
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
    AND lower(l.address) = {{ if eq .env.NETWORK "mainnet" }}'0xfddf38947afb03c621c71b06c9c70bce73f12999'{{ else if eq .env.NETWORK "hoodi" }}'0xcc820558b39ee15c7c45b59390b503b83fb499a8'{{ else }}''{{ end }}
    AND l.topic0 = '0x43b5213f0e1666cd0b8692a73686164c94deb955a59c65e10dee8bb958e7ce3e'
    AND l.topic1 IS NOT NULL
    AND length(l.data) >= 322;
