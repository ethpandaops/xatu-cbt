---
table: fct_staking_protocol_rate_update
type: scheduled
schedule: "@every 1h"
tags:
  - staking
dependencies:
  - "{{transformation}}.fct_lido_oracle_report"
  - "{{transformation}}.int_etherfi_exchange_rate"
  - "{{transformation}}.int_cbeth_exchange_rate"
  - "{{transformation}}.int_rocketpool_network_balance"
---
-- One branch per protocol, each producing the same columns. share_rate is ETH per token unit, and for
-- stETH and eETH, which rebase, ETH per share. APR compares each update with the protocol's previous one, except
-- Lido's, which takes the APR its oracle report states over the report's own period.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH updates AS (
    SELECT
        'lido' AS protocol, 'steth' AS token, share_rate,
        toNullable(post_total_pooled_ether_wei) AS total_pooled_ether_wei, toNullable(post_total_shares) AS total_shares,
        toNullable(apr) AS reported_apr,
        event_block_number, event_date_time, transaction_hash, log_index
    FROM {{ index .dep "{{transformation}}" "fct_lido_oracle_report" "helpers" "from" }} FINAL
    UNION ALL
    SELECT
        'etherfi', 'eeth', share_rate,
        toNullable(total_pooled_ether_wei), toNullable(total_shares),
        CAST(NULL AS Nullable(Float64)),
        event_block_number, event_date_time, transaction_hash, log_index
    FROM {{ index .dep "{{transformation}}" "int_etherfi_exchange_rate" "helpers" "from" }} FINAL
    UNION ALL
    SELECT
        'cbeth', 'cbeth', share_rate,
        CAST(NULL AS Nullable(UInt256)), CAST(NULL AS Nullable(UInt256)),
        CAST(NULL AS Nullable(Float64)),
        event_block_number, event_date_time, transaction_hash, log_index
    FROM {{ index .dep "{{transformation}}" "int_cbeth_exchange_rate" "helpers" "from" }} FINAL
    UNION ALL
    SELECT
        'rocketpool', 'reth', share_rate,
        toNullable(total_eth_wei), toNullable(reth_supply_wei),
        CAST(NULL AS Nullable(Float64)),
        event_block_number, event_date_time, transaction_hash, log_index
    FROM {{ index .dep "{{transformation}}" "int_rocketpool_network_balance" "helpers" "from" }} FINAL
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    event_date_time,
    protocol,
    token,
    share_rate,
    total_pooled_ether_wei,
    total_shares,
    multiIf(
        reported_apr IS NOT NULL,
        reported_apr,
        previous_rate > 0 AND event_date_time > previous_date_time,
        (share_rate / previous_rate - 1) * 31536000 / toFloat64(toInt64(event_date_time) - toInt64(previous_date_time)),
        NULL
    ) AS apr,
    event_block_number,
    transaction_hash,
    log_index
FROM (
    SELECT
        *,
        lagInFrame(share_rate, 1, 0) OVER w AS previous_rate,
        lagInFrame(event_date_time, 1, toDateTime(0)) OVER w AS previous_date_time
    FROM updates
    WINDOW w AS (PARTITION BY protocol, token ORDER BY event_block_number, log_index ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
);

DELETE FROM
  `{{ .self.database }}`.`{{ .self.table }}{{ if .clickhouse.cluster }}{{ .clickhouse.local_suffix }}{{ end }}`
{{ if .clickhouse.cluster }}
  ON CLUSTER '{{ .clickhouse.cluster }}'
{{ end }}
WHERE updated_date_time != fromUnixTimestamp({{ .task.start }})
{{ if .clickhouse.cluster }}
-- Finish the ON CLUSTER task without waiting for every replica, so a replica that is down can't leave it stuck in the DDL queue
SETTINGS lightweight_deletes_sync = 0
{{ end }};
