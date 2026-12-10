---
table: fct_address_eth_balance_by_key_exposure_daily
type: incremental
interval:
  type: slot
  min: 86400
  max: 86400
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 30s"
tags:
  - daily
  - execution
  - balance
dependencies:
  - "{{transformation}}.fct_address_eth_balance_daily"
---
-- fct_chainlink_price_daily has block intervals, so it can't be a declared dependency of this slot-interval model. It
-- is read directly, and when CHAINLINK_PRICE_FEEDS has an ETH/USD feed this first statement fails the task, so CBT
-- retries it, until the day's closing price is there.
SELECT throwIf(
    position('{{ default "" .env.CHAINLINK_PRICE_FEEDS }}', 'ETH/USD:') > 0
    AND (
        SELECT count()
        FROM (
            SELECT 1
            FROM `{{ .self.database }}`.`fct_chainlink_price_daily`
            WHERE feed = 'ETH/USD' AND day_start_date = toDate(fromUnixTimestamp({{ .bounds.end }})) - 1
            LIMIT 1
        )
    ) = 0,
    'fct_chainlink_price_daily has no ETH/USD close for the day yet'
);

INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    toDate(fromUnixTimestamp({{ .bounds.end }})) - 1 AS d,
    (
        SELECT argMax(close, updated_date_time)
        FROM `{{ .self.database }}`.`fct_chainlink_price_daily`
        WHERE feed = 'ETH/USD' AND day_start_date = d
    ) AS price
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    d AS day_start_date,
    key_exposure,
    multiIf(
        wei >= toUInt256('100000000000000000000000'), 100000,
        wei >= toUInt256('10000000000000000000000'), 10000,
        wei >= toUInt256('1000000000000000000000'), 1000,
        wei >= toUInt256('100000000000000000000'), 100,
        wei >= toUInt256('10000000000000000000'), 10,
        1
    ) AS eth_tier,
    multiIf(
        toFloat64(wei) / 1e18 * price >= 1e9, 1000000000,
        toFloat64(wei) / 1e18 * price >= 1e8, 100000000,
        toFloat64(wei) / 1e18 * price >= 1e7, 10000000,
        toFloat64(wei) / 1e18 * price >= 1e6, 1000000,
        0
    ) AS usd_tier,
    toUInt32(count()) AS address_count,
    sum(wei) AS balance,
    if(price > 0, price, NULL) AS eth_usd_price
FROM (
    SELECT key_exposure, balance AS wei
    FROM {{ index .dep "{{transformation}}" "fct_address_eth_balance_daily" "helpers" "from" }} FINAL
    WHERE day_start_date = d AND balance >= toUInt256('1000000000000000000')
)
GROUP BY key_exposure, eth_tier, usd_tier
