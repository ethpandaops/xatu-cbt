---
table: int_lido_withdrawal_queue_event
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
-- Events of the Lido withdrawal queue, whose address differs per network:
-- WithdrawalRequested(uint256 indexed requestId, address indexed requestor, address indexed owner, uint256 amountOfStETH, uint256 amountOfShares)
-- WithdrawalsFinalized(uint256 indexed from, uint256 indexed to, uint256 amountOfETHLocked, uint256 sharesToBurn, uint256 timestamp)
-- WithdrawalClaimed(uint256 indexed requestId, address indexed owner, address indexed receiver, uint256 amountOfETH)
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    multiIf(
        l.topic0 = '0xf0cb471f23fb74ea44b8252eb1881a2dca546288d9f6e90d1a0e82fe0ed342ab', 'requested',
        l.topic0 = '0x197874c72af6a06fb0aa4fab45fd39c7cb61ac0992159872dc3295207da7e9eb', 'finalized',
        'claimed'
    ) AS event_name,
    toUInt64(reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(l.topic1), 3))))) AS request_id_from,
    if(
        event_name = 'finalized',
        toUInt64(reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(l.topic2), 3))))),
        request_id_from
    ) AS request_id_to,
    if(event_name = 'requested', lower(concat('0x', substring(assumeNotNull(l.topic2), 27))), '') AS requestor,
    multiIf(
        event_name = 'requested', lower(concat('0x', substring(assumeNotNull(l.topic3), 27))),
        event_name = 'claimed', lower(concat('0x', substring(assumeNotNull(l.topic2), 27))),
        ''
    ) AS owner,
    if(event_name = 'claimed', lower(concat('0x', substring(assumeNotNull(l.topic3), 27))), '') AS receiver,
    if(event_name = 'requested', reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(l.data), 3, 64)))), toUInt256(0)) AS steth_amount_wei,
    if(event_name != 'claimed', reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(l.data), 67, 64)))), toUInt256(0)) AS shares,
    if(event_name != 'requested', reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(l.data), 3, 64)))), toUInt256(0)) AS eth_amount_wei,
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
    AND lower(l.address) = {{ if eq .env.NETWORK "mainnet" }}'0x889edc2edab5f40e902b864ad4d7ade8e412f9b1'{{ else if eq .env.NETWORK "hoodi" }}'0xfe56573178f1bcdf53f01a6e9977670dcbbd9186'{{ else }}''{{ end }}
    AND (
        (l.topic0 = '0xf0cb471f23fb74ea44b8252eb1881a2dca546288d9f6e90d1a0e82fe0ed342ab' AND l.topic3 IS NOT NULL AND length(l.data) = 130)
        OR (l.topic0 = '0x197874c72af6a06fb0aa4fab45fd39c7cb61ac0992159872dc3295207da7e9eb' AND l.topic2 IS NOT NULL AND length(l.data) = 194)
        OR (l.topic0 = '0x6ad26c5e238e7d002799f9a5db07e81ef14e37386ae03496d7a7ef04713e145b' AND l.topic3 IS NOT NULL AND length(l.data) = 66)
    );
