---
table: int_etherfi_deposit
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
WITH reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(l.data), 67, 64)))) AS source_id
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    lower(concat('0x', substring(l.topic1, 27))) AS account,
    if(
        l.topic0 = '0xa241faf62e66ce518d1934ce4c936d806a02289ba483fac23beb8c15755be90d',
        multiIf(
            source_id = 0, 'undefined',
            source_id = 1, 'eeth',
            source_id = 2, 'ether_fan',
            source_id = 3, 'delegated_staking',
            toString(source_id)
        ),
        ''
    ) AS source,
    if(
        l.topic0 = '0xa241faf62e66ce518d1934ce4c936d806a02289ba483fac23beb8c15755be90d',
        lower(concat('0x', substring(assumeNotNull(l.data), 155, 40))),
        ''
    ) AS referral,
    reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(l.data), 3, 64)))) AS amount_wei,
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
    -- Rebase transactions mint the protocol fee and MembershipManager's rewards through depositToRecipient, which emits Deposit with no ETH entering the pool
    AND l.transaction_hash GLOBAL NOT IN (
        SELECT transaction_hash
        FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND address = '0x308861a430be4cce5502d0a12724771fc6daf216'
            AND topic0 = '0x11c6bf55864ff83827df712625d7a80e5583eef0264921025e7cd22003a21511'
    )
    AND l.topic0 IN (
        '0xa241faf62e66ce518d1934ce4c936d806a02289ba483fac23beb8c15755be90d',
        '0xe1fffcc4923d04b559f4d29a8bfc6cda04eb5b0d3c460751c2402c5c5cc9109c'
    )
    AND l.topic1 IS NOT NULL
    AND l.data IS NOT NULL;
