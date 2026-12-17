---
table: int_eigenlayer_allocation_event
type: incremental
interval:
  type: block
  max: 50000
limits:
  min: 17445000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 30s"
tags:
  - execution
  - eigenlayer
dependencies:
  - "{{external}}.canonical_execution_logs"
  - "{{external}}.canonical_execution_block"
---
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    multiIf(
        topic0 = '0x1487af5418c47ee5ea45ef4a93398668120890774a9e13487e61e9dc3baf76dd', 'allocation_updated',
        topic0 = '0xacf9095feb3a370c9cf692421c69ef320d4db5c66e6a7d29c7694eb02364fc55', 'encumbered_magnitude_updated',
        topic0 = '0x1c6458079a41077d003c11faf9bf097e693bd67979e4e6500bac7b29db779b5c', 'max_magnitude_updated',
        topic0 = '0x4e85751d6331506c6c62335f207eb31f12a61e570f34f5c17640308785c6d4db', 'allocation_delay_set',
        topic0 = '0x7ab260fe0af193db5f4986770d831bda4ea46099dc817e8b6716dcae8af8e88b', 'strategy_added_to_operator_set',
        'strategy_removed_from_operator_set'
    ) AS event_name,
    if(
        topic0 IN ('0x7ab260fe0af193db5f4986770d831bda4ea46099dc817e8b6716dcae8af8e88b', '0x7b4b073d80dcac55a11177d8459ad9f664ceeb91f71f27167bb14f8152a7eeee'),
        '',
        lower(concat('0x', substring(w0, 25)))
    ) AS operator,
    multiIf(
        topic0 = '0x1487af5418c47ee5ea45ef4a93398668120890774a9e13487e61e9dc3baf76dd', lower(concat('0x', substring(w1, 25))),
        topic0 IN ('0x7ab260fe0af193db5f4986770d831bda4ea46099dc817e8b6716dcae8af8e88b', '0x7b4b073d80dcac55a11177d8459ad9f664ceeb91f71f27167bb14f8152a7eeee'),
            lower(concat('0x', substring(w0, 25))),
        ''
    ) AS avs,
    CAST(multiIf(
        topic0 = '0x1487af5418c47ee5ea45ef4a93398668120890774a9e13487e61e9dc3baf76dd', toUInt32(reinterpretAsUInt256(reverse(unhex(w2)))),
        topic0 IN ('0x7ab260fe0af193db5f4986770d831bda4ea46099dc817e8b6716dcae8af8e88b', '0x7b4b073d80dcac55a11177d8459ad9f664ceeb91f71f27167bb14f8152a7eeee'),
            toUInt32(reinterpretAsUInt256(reverse(unhex(w1)))),
        NULL
    ), 'Nullable(UInt32)') AS operator_set_id,
    multiIf(
        topic0 = '0x1487af5418c47ee5ea45ef4a93398668120890774a9e13487e61e9dc3baf76dd', lower(concat('0x', substring(w3, 25))),
        topic0 IN ('0xacf9095feb3a370c9cf692421c69ef320d4db5c66e6a7d29c7694eb02364fc55', '0x1c6458079a41077d003c11faf9bf097e693bd67979e4e6500bac7b29db779b5c'),
            lower(concat('0x', substring(w1, 25))),
        topic0 IN ('0x7ab260fe0af193db5f4986770d831bda4ea46099dc817e8b6716dcae8af8e88b', '0x7b4b073d80dcac55a11177d8459ad9f664ceeb91f71f27167bb14f8152a7eeee'),
            lower(concat('0x', substring(w2, 25))),
        ''
    ) AS strategy,
    CAST(multiIf(
        topic0 = '0x1487af5418c47ee5ea45ef4a93398668120890774a9e13487e61e9dc3baf76dd', toUInt64(reinterpretAsUInt256(reverse(unhex(w4)))),
        topic0 IN ('0xacf9095feb3a370c9cf692421c69ef320d4db5c66e6a7d29c7694eb02364fc55', '0x1c6458079a41077d003c11faf9bf097e693bd67979e4e6500bac7b29db779b5c'),
            toUInt64(reinterpretAsUInt256(reverse(unhex(w2)))),
        NULL
    ), 'Nullable(UInt64)') AS magnitude,
    CAST(multiIf(
        topic0 = '0x1487af5418c47ee5ea45ef4a93398668120890774a9e13487e61e9dc3baf76dd', toUInt32(reinterpretAsUInt256(reverse(unhex(w5)))),
        topic0 = '0x4e85751d6331506c6c62335f207eb31f12a61e570f34f5c17640308785c6d4db', toUInt32(reinterpretAsUInt256(reverse(unhex(w2)))),
        NULL
    ), 'Nullable(UInt32)') AS effect_block,
    CAST(if(
        topic0 = '0x4e85751d6331506c6c62335f207eb31f12a61e570f34f5c17640308785c6d4db',
        toUInt32(reinterpretAsUInt256(reverse(unhex(w1)))),
        NULL
    ), 'Nullable(UInt32)') AS allocation_delay_blocks,
    block_number AS event_block_number,
    block_date_time AS event_date_time,
    transaction_hash,
    log_index
FROM
(
    SELECT
        l.topic0 AS topic0,
        substring(ifNull(l.data, ''), 3, 64) AS w0,
        substring(ifNull(l.data, ''), 67, 64) AS w1,
        substring(ifNull(l.data, ''), 131, 64) AS w2,
        substring(ifNull(l.data, ''), 195, 64) AS w3,
        substring(ifNull(l.data, ''), 259, 64) AS w4,
        substring(ifNull(l.data, ''), 323, 64) AS w5,
        l.block_number AS block_number,
        b.block_date_time AS block_date_time,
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
        -- AllocationManager
        AND l.address = '0x948a420b8cc1d6bfd0b6087c2e7c344a2cd0bc39'
        AND l.topic0 IN (
            '0x1487af5418c47ee5ea45ef4a93398668120890774a9e13487e61e9dc3baf76dd',
            '0xacf9095feb3a370c9cf692421c69ef320d4db5c66e6a7d29c7694eb02364fc55',
            '0x1c6458079a41077d003c11faf9bf097e693bd67979e4e6500bac7b29db779b5c',
            '0x4e85751d6331506c6c62335f207eb31f12a61e570f34f5c17640308785c6d4db',
            '0x7ab260fe0af193db5f4986770d831bda4ea46099dc817e8b6716dcae8af8e88b',
            '0x7b4b073d80dcac55a11177d8459ad9f664ceeb91f71f27167bb14f8152a7eeee'
        )
);
