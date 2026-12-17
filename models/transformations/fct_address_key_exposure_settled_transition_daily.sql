---
table: fct_address_key_exposure_settled_transition_daily
type: incremental
interval:
  type: slot
  min: 86400
  max: 86400
fill:
  direction: "tail"
  allow_gap_skipping: false
  buffer: 518400
schedules:
  forwardfill: "@every 30s"
tags:
  - daily
  - execution
  - balance
dependencies:
  - "{{transformation}}.fct_address_eth_balance_daily"
---
-- The fill buffer waits for the 6 days after the day. CBT doesn't check the days before it, so this statement fails
-- the task, and CBT retries it, until fct_address_eth_balance_daily has every day from 7 before, or from its first
-- day when that is later. Days without 7 days before them get no rows, since a hold can't be told there.
WITH
    toDate(fromUnixTimestamp({{ .bounds.end }})) - 1 AS d,
    (SELECT min(day_start_date) FROM {{ index .dep "{{transformation}}" "fct_address_eth_balance_daily" "helpers" "from" }}) AS first_day
SELECT throwIf(
    (
        SELECT count()
        FROM (
            SELECT DISTINCT day_start_date
            FROM {{ index .dep "{{transformation}}" "fct_address_eth_balance_daily" "helpers" "from" }}
            WHERE day_start_date BETWEEN greatest(d - 7, first_day) AND d + 6
        )
    ) < dateDiff('day', greatest(d - 7, first_day), d + 6) + 1,
    'fct_address_eth_balance_daily does not have every day from 7 before the day to 6 after it yet'
);

INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    toDate(fromUnixTimestamp({{ .bounds.end }})) - 1 AS d,
    toUInt256('1000000000000000000') AS floor_wei,
    (
        SELECT (min(block_number), max(block_number))
        FROM `{{ .self.database }}`.`int_execution_block_by_date`
        WHERE toDate(block_date_time) = d
    ) AS day_blocks,
    (SELECT min(day_start_date) FROM {{ index .dep "{{transformation}}" "fct_address_eth_balance_daily" "helpers" "from" }}) AS first_day
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    d AS day_start_date,
    if(wei_before >= floor_wei, exposure_before, 'below_1_eth') AS from_key_exposure,
    if(wei_after >= floor_wei, exposure_after, 'below_1_eth') AS to_key_exposure,
    multiIf(
        greatest(wei_before, wei_after) >= toUInt256('100000000000000000000000'), 100000,
        greatest(wei_before, wei_after) >= toUInt256('10000000000000000000000'), 10000,
        greatest(wei_before, wei_after) >= toUInt256('1000000000000000000000'), 1000,
        greatest(wei_before, wei_after) >= toUInt256('100000000000000000000'), 100,
        greatest(wei_before, wei_after) >= toUInt256('10000000000000000000'), 10,
        1
    ) AS eth_tier,
    first_signed,
    toUInt32(count()) AS address_count,
    sum(if(wei_before >= floor_wei, wei_before, toUInt256(0))) AS balance_before,
    sum(if(wei_after >= floor_wei, wei_after, toUInt256(0))) AS balance_after
FROM (
    SELECT
        address,
        maxIf(balance, day_start_date = d - 1) AS wei_before,
        maxIf(balance, day_start_date = d) AS wei_after,
        anyIf(key_exposure, day_start_date = d - 1) AS exposure_before,
        anyIf(key_exposure, day_start_date = d) AS exposure_after,
        address GLOBAL IN (
            SELECT address
            FROM `{{ .self.database }}`.`int_address_first_signed`
            WHERE block_number BETWEEN day_blocks.1 AND day_blocks.2
        ) AS first_signed,
        countIf(day_start_date < d AND key_exposure = 'never_signed' AND balance >= floor_wei) AS never_signed_days_before,
        countIf(day_start_date >= d AND key_exposure = 'never_signed' AND balance >= floor_wei) AS never_signed_days_from
    FROM {{ index .dep "{{transformation}}" "fct_address_eth_balance_daily" "helpers" "from" }} FINAL
    WHERE d - 7 >= first_day
        AND day_start_date BETWEEN d - 7 AND d + 6
        AND (key_exposure = 'never_signed' OR day_start_date IN (d - 1, d))
    GROUP BY address
)
WHERE (never_signed_days_before = 7 AND NOT (exposure_after = 'never_signed' AND wei_after >= floor_wei))
    OR (never_signed_days_from = 7 AND NOT (exposure_before = 'never_signed' AND wei_before >= floor_wei))
GROUP BY from_key_exposure, to_key_exposure, eth_tier, first_signed
