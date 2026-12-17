---
table: fct_layerzero_oft_adapter_balance_daily
type: scheduled
schedule: "@every 1h"
tags:
  - daily
  - execution
  - bridge
  - layerzero
dependencies:
  - "{{transformation}}.int_layerzero_oft_adapter_transfer"
---
-- What each LayerZero OFT adapter locked and released per day, and the token
-- balance it held at the end of the day: one row per adapter, token and day with
-- a transfer. Days without one have no row, and the balance carries over from the
-- adapter's previous row.
--
-- balance is every transfer in minus every transfer out since tracking began,
-- which is what the adapter holds when tracking covers its whole history.
-- bridged_balance counts only lock and release, so the gap between the two is
-- liquidity, donations and withdrawals that did not go through the bridge.
-- Each run rewrites every row from int_layerzero_oft_adapter_transfer.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    day_start_date,
    adapter,
    token,
    locked_amount,
    released_amount,
    other_in_amount,
    other_out_amount,
    lock_count,
    release_count,
    other_count,
    sum(toInt256(locked_amount) + toInt256(other_in_amount) - toInt256(released_amount) - toInt256(other_out_amount))
        OVER (PARTITION BY adapter, token ORDER BY day_start_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS balance,
    sum(toInt256(locked_amount) - toInt256(released_amount))
        OVER (PARTITION BY adapter, token ORDER BY day_start_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS bridged_balance
FROM (
    SELECT
        toDate(block_date_time) AS day_start_date,
        adapter,
        token,
        sumIf(amount, kind = 'lock') AS locked_amount,
        sumIf(amount, kind = 'release') AS released_amount,
        sumIf(amount, kind = 'other' AND direction = 'in') AS other_in_amount,
        sumIf(amount, kind = 'other' AND direction = 'out') AS other_out_amount,
        toUInt32(countIf(kind = 'lock')) AS lock_count,
        toUInt32(countIf(kind = 'release')) AS release_count,
        toUInt32(countIf(kind = 'other')) AS other_count
    FROM {{ index .dep "{{transformation}}" "int_layerzero_oft_adapter_transfer" "helpers" "from" }} FINAL
    GROUP BY day_start_date, adapter, token
)
