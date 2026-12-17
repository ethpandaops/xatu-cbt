---
table: int_lido_node_operator_event
type: incremental
interval:
  type: block
  max: 50000
limits:
  min: 11480000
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
-- The node operator registries of Lido's curated (module 1) and simple DVT (module 2) modules emit
-- NodeOperatorAdded(uint256 nodeOperatorId, string name, address rewardAddress, uint64 stakingLimit) and
-- NodeOperatorNameSet(uint256 indexed nodeOperatorId, string name). Their strings are not padded to 32 bytes,
-- so a name is read by its length. Other Lido modules publish no operator names.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    staking_module_id,
    node_operator_id,
    event_name,
    unhex(substring(d, 67 + 2 * name_offset, 2 * toUInt64(reinterpretAsUInt256(reverse(unhex(substring(d, 3 + 2 * name_offset, 64))))))) AS name,
    event_block_number,
    event_date_time,
    transaction_hash,
    log_index
FROM (
    SELECT
        if(l.address = {{ if eq .env.NETWORK "mainnet" }}'0x55032650b14df07b85bf18a3a3ec8e0af2e028d5'{{ else }}''{{ end }}, 1, 2) AS staking_module_id,
        if(l.topic0 = '0xc52ec0ad7872dae440d886040390c13677df7bf3cca136d8d81e5e5e7dd62ff1', 'added', 'name_set') AS event_name,
        assumeNotNull(l.data) AS d,
        toUInt64(reinterpretAsUInt256(reverse(unhex(
            if(event_name = 'added', substring(d, 3, 64), substring(assumeNotNull(l.topic1), 3))
        )))) AS node_operator_id,
        toUInt64(reinterpretAsUInt256(reverse(unhex(substring(d, if(event_name = 'added', 67, 3), 64))))) AS name_offset,
        l.block_number AS event_block_number,
        b.block_date_time AS event_date_time,
        l.transaction_hash AS transaction_hash,
        l.log_index AS log_index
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
        AND l.address IN {{ if eq .env.NETWORK "mainnet" }}('0x55032650b14df07b85bf18a3a3ec8e0af2e028d5', '0xae7b191a31f627b4eb1d4dac64eab9976995b433'){{ else }}(''){{ end }}
        AND (
            (l.topic0 = '0xc52ec0ad7872dae440d886040390c13677df7bf3cca136d8d81e5e5e7dd62ff1' AND length(l.data) >= 322)
            OR (l.topic0 = '0xcb16868f4831cc58a28d413f658752a2958bd1f50e94ed6391716b936c48093b' AND l.topic1 IS NOT NULL AND length(l.data) >= 130)
        )
);
