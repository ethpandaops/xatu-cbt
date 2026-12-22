---
table: int_lido_exit_request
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
-- ValidatorExitRequest(uint256 indexed stakingModuleId, uint256 indexed nodeOperatorId, uint256 indexed validatorIndex, bytes validatorPubkey, uint256 timestamp)
-- emitted by the Lido validators exit bus oracle, whose address differs per network.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toUInt32(reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(l.topic1), 3))))) AS staking_module_id,
    toUInt64(reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(l.topic2), 3))))) AS node_operator_id,
    toUInt32(reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(l.topic3), 3))))) AS validator_index,
    lower(concat('0x', substring(assumeNotNull(l.data), 195, 96))) AS pubkey,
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
    AND lower(l.address) = {{ if eq .env.NETWORK "mainnet" }}'0x0de4ea0184c2ad0baca7183356aea5b8d5bf5c6e'{{ else if eq .env.NETWORK "hoodi" }}'0x8664d394c2b3278f26a1b44b967aef99707eeab2'{{ else }}''{{ end }}
    AND l.topic0 = '0x96395f55c4997466e5035d777f0e1ba82b8cae217aaad05cf07839eb7c75bcf2'
    AND l.topic1 IS NOT NULL
    AND l.topic2 IS NOT NULL
    AND l.topic3 IS NOT NULL
    AND substring(assumeNotNull(l.data), 131, 64) = '0000000000000000000000000000000000000000000000000000000000000030';
