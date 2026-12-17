---
table: int_lido_signing_key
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
-- SigningKeyAdded(uint256 indexed nodeOperatorId, bytes pubkey) and SigningKeyRemoved(uint256 indexed nodeOperatorId, bytes pubkey).
-- Lido adds modules over time and keys predate the staking router, so every emitter is kept and
-- consumers join int_lido_staking_module on module_address.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    if(l.topic0 = '0xc77a17d6b857abe6d6e6c37301621bc72c4dd52fa8830fb54dfa715c04911a89', 'added', 'removed') AS event_name,
    lower(l.address) AS module_address,
    toUInt64(reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(l.topic1), 3))))) AS node_operator_id,
    lower(concat('0x', substring(assumeNotNull(l.data), 131, 96))) AS pubkey,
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
    AND l.topic0 IN (
        '0xc77a17d6b857abe6d6e6c37301621bc72c4dd52fa8830fb54dfa715c04911a89',
        '0xea4b75aaf57196f73d338cadf79ecd0a437902e2dd0d2c4c2cf3ea71b8ab27b9'
    )
    AND l.topic1 IS NOT NULL
    AND substring(assumeNotNull(l.data), 67, 64) = '0000000000000000000000000000000000000000000000000000000000000030';
