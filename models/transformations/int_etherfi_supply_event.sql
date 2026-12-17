---
table: int_etherfi_supply_event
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
WITH zero_transfers AS (
    SELECT
        block_number,
        transaction_hash,
        log_index,
        address,
        topic0,
        topic1,
        topic2,
        reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(data), 3, 64)))) AS value
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND address IN (
            '0x35fa164735182de50811e8e2e824cfb9b6118ac2',
            '0xcd5fe23c85820f7b72d0926fc9b05b43e359b7ee'
        )
        AND topic0 IN (
            '0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef',
            '0x9d9c909296d9c674451c0c24f02cb64981eb3b727f99865939192f880a755dcb'
        )
        AND (
            topic1 = '0x0000000000000000000000000000000000000000000000000000000000000000'
            OR topic2 = '0x0000000000000000000000000000000000000000000000000000000000000000'
        )
        AND data IS NOT NULL
),
supply AS (
    SELECT
        'eeth' AS token,
        s.block_number,
        s.transaction_hash,
        s.log_index,
        s.topic1,
        s.topic2,
        t.value AS amount_wei,
        s.value AS shares
    FROM zero_transfers AS s
    -- eETH emits Transfer (the amount) immediately before TransferShares (the shares) for every mint and burn
    INNER JOIN zero_transfers AS t
        ON t.block_number = s.block_number
        AND t.transaction_hash = s.transaction_hash
        AND t.log_index + 1 = s.log_index
        AND t.topic1 = s.topic1
        AND t.topic2 = s.topic2
    WHERE s.address = '0x35fa164735182de50811e8e2e824cfb9b6118ac2'
        AND s.topic0 = '0x9d9c909296d9c674451c0c24f02cb64981eb3b727f99865939192f880a755dcb'
        AND t.address = '0x35fa164735182de50811e8e2e824cfb9b6118ac2'
        AND t.topic0 = '0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef'

    UNION ALL

    SELECT
        'weeth' AS token,
        block_number,
        transaction_hash,
        log_index,
        topic1,
        topic2,
        value AS amount_wei,
        value AS shares
    FROM zero_transfers
    WHERE address = '0xcd5fe23c85820f7b72d0926fc9b05b43e359b7ee'
        AND topic0 = '0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef'
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    s.token,
    if(s.topic1 = '0x0000000000000000000000000000000000000000000000000000000000000000', 'mint', 'burn') AS event_name,
    lower(concat('0x', substring(
        if(s.topic1 = '0x0000000000000000000000000000000000000000000000000000000000000000', assumeNotNull(s.topic2), assumeNotNull(s.topic1)),
        27
    ))) AS account,
    s.amount_wei,
    s.shares,
    s.block_number AS event_block_number,
    b.block_date_time AS event_date_time,
    s.transaction_hash,
    s.log_index
FROM supply AS s
GLOBAL INNER JOIN
(
    SELECT block_number, block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
) AS b ON s.block_number = b.block_number
WHERE s.topic1 IS NOT NULL
    AND s.topic2 IS NOT NULL
    AND s.topic1 != s.topic2;
