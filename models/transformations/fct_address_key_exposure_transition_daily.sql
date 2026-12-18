---
table: fct_address_key_exposure_transition_daily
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
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    toDate(fromUnixTimestamp({{ .bounds.end }})) - 1 AS d,
    toUInt256('1000000000000000000') AS floor_wei,
    (
        SELECT (min(block_number), max(block_number))
        FROM `{{ .self.database }}`.`int_execution_block_by_date`
        WHERE toDate(block_date_time) = d
    ) AS day_blocks,
    (
        SELECT count() > 0
        FROM (
            SELECT 1
            FROM {{ index .dep "{{transformation}}" "fct_address_eth_balance_daily" "helpers" "from" }}
            WHERE day_start_date = d - 1
            LIMIT 1
        )
    ) AS has_day_before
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
        ) AS first_signed
    FROM {{ index .dep "{{transformation}}" "fct_address_eth_balance_daily" "helpers" "from" }} FINAL
    WHERE day_start_date IN (d - 1, d) AND has_day_before
    GROUP BY address
)
WHERE wei_before >= floor_wei OR wei_after >= floor_wei
GROUP BY from_key_exposure, to_key_exposure, eth_tier, first_signed
