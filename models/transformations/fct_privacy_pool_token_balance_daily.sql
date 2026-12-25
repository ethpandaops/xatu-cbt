---
table: fct_privacy_pool_token_balance_daily
type: scheduled
schedule: "@every 1h"
tags:
  - daily
  - execution
  - privacy_pool
dependencies:
  - "{{transformation}}.int_privacy_pool_token_flow"
---
-- Token balance of each privacy pool contract at the end of each day it changed, and what left without an event of
-- the contract to match. Rebuilt whole on every run. Only tokens the contract has recorded at least once are kept,
-- because any token can emit a Transfer that names the contract. unexplained_outflow compares net amounts within a
-- transaction, so a deposit and a withdrawal in one transaction don't hide or create a difference.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
flows AS (
    SELECT
        toDate(block_date_time) AS day,
        protocol,
        pool_address,
        token_address,
        inflow,
        outflow,
        greatest(
            (toInt256(outflow) - toInt256(inflow))
            - (toInt256(ifNull(recorded_outflow, outflow)) - toInt256(ifNull(recorded_inflow, inflow))),
            toInt256(0)
        ) AS unexplained
    FROM {{ index .dep "{{transformation}}" "int_privacy_pool_token_flow" "helpers" "from" }} FINAL
    WHERE (pool_address, token_address) GLOBAL IN (
        SELECT pool_address, token_address
        FROM {{ index .dep "{{transformation}}" "int_privacy_pool_token_flow" "helpers" "from" }} FINAL
        WHERE recorded_inflow > 0 OR recorded_outflow > 0
    )
),
days AS (
    SELECT
        day,
        any(protocol) AS protocol,
        pool_address,
        token_address,
        sum(inflow) AS total_in,
        sum(outflow) AS total_out,
        toUInt256(sum(unexplained)) AS total_unexplained,
        toUInt32(countIf(unexplained > 0)) AS unexplained_count,
        toUInt32(count()) AS transactions
    FROM flows
    GROUP BY day, pool_address, token_address
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    day AS day_start_date,
    protocol,
    pool_address,
    token_address,
    sum(toInt256(total_in) - toInt256(total_out)) OVER (
        PARTITION BY pool_address, token_address ORDER BY day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS balance,
    total_in AS inflow,
    total_out AS outflow,
    total_unexplained AS unexplained_outflow,
    unexplained_count AS unexplained_transaction_count,
    transactions AS transaction_count
FROM days;

DELETE FROM
  `{{ .self.database }}`.`{{ .self.table }}{{ if .clickhouse.cluster }}{{ .clickhouse.local_suffix }}{{ end }}`
{{ if .clickhouse.cluster }}
  ON CLUSTER '{{ .clickhouse.cluster }}'
{{ end }}
WHERE updated_date_time < fromUnixTimestamp({{ .task.start }})
{{ if .clickhouse.cluster }}
SETTINGS lightweight_deletes_sync = 0
{{ end }};
