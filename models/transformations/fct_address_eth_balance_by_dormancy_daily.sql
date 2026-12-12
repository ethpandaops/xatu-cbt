---
table: fct_address_eth_balance_by_dormancy_daily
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
  - "{{transformation}}.fct_address_signing_after_dormancy_daily"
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
    toDateTime(d + 1) AS day_end,
    toUInt256('1000000000000000000') AS floor_wei,
    (
        SELECT toUInt32(max(block_number))
        FROM `{{ .self.database }}`.`int_execution_block_by_date`
        WHERE toDate(block_date_time) = d
    ) AS d_last,
    (
        SELECT argMax(close, updated_date_time)
        FROM `{{ .self.database }}`.`fct_chainlink_price_daily`
        WHERE feed = 'ETH/USD' AND day_start_date = d
    ) AS price,
    holders AS (
        SELECT address, balance
        FROM {{ index .dep "{{transformation}}" "fct_address_eth_balance_daily" "helpers" "from" }} FINAL
        WHERE day_start_date = d AND key_exposure = 'signed' AND balance >= floor_wei
    ),
    silent_since AS (
        SELECT
            h.address AS address,
            h.balance AS balance,
            multiIf(
                w.address != '', w.previous_block_date_time,
                l.address != '', l.last,
                day_end
            ) AS since
        FROM holders AS h
        LEFT JOIN (
            SELECT address, argMin(previous_block_date_time, block_number) AS previous_block_date_time
            FROM `{{ .self.database }}`.`int_address_signing_after_dormancy`
            WHERE block_number > d_last
                AND previous_block_number <= d_last
                AND address GLOBAL IN (SELECT address FROM holders)
            GROUP BY address
        ) AS w ON w.address = h.address
        LEFT JOIN (
            SELECT address, argMax(block_date_time, block_number) AS last
            FROM `{{ .self.database }}`.`int_address_last_signed`
            WHERE address GLOBAL IN (SELECT address FROM holders)
            GROUP BY address
        ) AS l ON l.address = h.address
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    d AS day_start_date,
    dormancy,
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
    toUInt32(countIf(NOT is_woken)) AS address_count,
    sumIf(wei, NOT is_woken) AS balance,
    toUInt32(countIf(is_woken)) AS woken_address_count,
    sumIf(wei, is_woken) AS woken_balance,
    if(price > 0, price, NULL) AS eth_usd_price
FROM (
    SELECT
        balance AS wei,
        false AS is_woken,
        multiIf(
            since < day_end - INTERVAL 8 YEAR, 8,
            since < day_end - INTERVAL 5 YEAR, 5,
            since < day_end - INTERVAL 3 YEAR, 3,
            since < day_end - INTERVAL 1 YEAR, 1,
            0
        ) AS dormancy
    FROM silent_since
    UNION ALL
    SELECT balance, true, dormancy
    FROM {{ index .dep "{{transformation}}" "fct_address_signing_after_dormancy_daily" "helpers" "from" }} FINAL
    WHERE day_start_date = d
)
GROUP BY dormancy, eth_tier, usd_tier
SETTINGS
    join_algorithm = 'hash'
