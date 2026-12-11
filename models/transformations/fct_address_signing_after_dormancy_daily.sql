---
table: fct_address_signing_after_dormancy_daily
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
-- int_address_last_signed has block intervals, so it can't be a declared dependency of this slot-interval model. This
-- statement fails the task, and CBT retries it, until it has passed the day's last block, which means it has written
-- every int_address_signing_after_dormancy row of the day.
WITH
    toDate(fromUnixTimestamp({{ .bounds.end }})) - 1 AS d,
    (
        SELECT max(block_number)
        FROM `{{ .self.database }}`.`int_execution_block_by_date`
        WHERE toDate(block_date_time) = d
    ) AS d_last
SELECT throwIf(
    (
        SELECT count()
        FROM (
            SELECT 1
            FROM `{{ .self.database }}`.`int_address_last_signed`
            WHERE block_number >= d_last
            LIMIT 1
        )
    ) = 0,
    'int_address_last_signed has not passed the day yet'
);

INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    toDate(fromUnixTimestamp({{ .bounds.end }})) - 1 AS d,
    toUInt256('1000000000000000000') AS floor_wei,
    (
        SELECT (min(block_number), max(block_number))
        FROM `{{ .self.database }}`.`int_execution_block_by_date`
        WHERE toDate(block_date_time) = d
    ) AS day_blocks
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    d AS day_start_date,
    w.address AS address,
    w.first.1 AS block_number,
    w.first.2 AS block_date_time,
    w.first.3 AS previous_block_date_time,
    multiIf(
        w.first.3 < w.first.2 - INTERVAL 8 YEAR, 8,
        w.first.3 < w.first.2 - INTERVAL 5 YEAR, 5,
        w.first.3 < w.first.2 - INTERVAL 3 YEAR, 3,
        1
    ) AS dormancy,
    p.balance AS balance
FROM (
    SELECT address, argMin((block_number, block_date_time, previous_block_date_time), block_number) AS first
    FROM `{{ .self.database }}`.`int_address_signing_after_dormancy`
    WHERE block_number BETWEEN toUInt32(day_blocks.1) AND toUInt32(day_blocks.2)
    GROUP BY address
) AS w
INNER JOIN (
    SELECT address, balance
    FROM {{ index .dep "{{transformation}}" "fct_address_eth_balance_daily" "helpers" "from" }} FINAL
    WHERE day_start_date = d - 1 AND key_exposure = 'signed' AND balance >= floor_wei
) AS p ON p.address = w.address
