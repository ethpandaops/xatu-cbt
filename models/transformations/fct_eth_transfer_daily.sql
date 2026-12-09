---
table: fct_eth_transfer_daily
type: incremental
interval:
  type: block
  max: 100000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1h"
  backfill: "@every 5m"
tags:
  - daily
  - execution
  - transfer
  - glamsterdam
  - eip7708
dependencies:
  - "{{transformation}}.int_transaction_eth_transfer"
  - "{{transformation}}.int_execution_block_by_date"
---
-- Daily ETH moved, from the EIP-7708 Transfer logs in int_transaction_eth_transfer. value counts ETH that
-- passes through a contract once per hop, and leaves out fees and withdrawals, which emit no Transfer log.
--
-- The block range is widened to the whole days it touches, so the day at the head is rewritten with its later
-- blocks and the ReplacingMergeTree keeps the latest row. int_execution_block_by_date finds the blocks of
-- those days.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    day_bounds AS (
        SELECT
            toDate(min(block_date_time)) AS min_day,
            toDate(max(block_date_time)) AS max_day
        FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND block_number > 0
    ),
    block_range AS (
        SELECT
            min(block_number) AS min_block,
            max(block_number) AS max_block
        FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
        WHERE block_date_time >= (SELECT min_day FROM day_bounds)
            AND block_date_time < (SELECT max_day FROM day_bounds) + INTERVAL 1 DAY
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toDate(block_date_time) AS day_start_date,
    toUInt32(count()) AS transfer_count,
    toUInt32(uniqExact(transaction_hash)) AS transaction_count,
    sum(value) AS value,
    toUInt32(uniqExact(sender)) AS sender_count,
    toUInt32(uniqExact(recipient)) AS recipient_count
FROM {{ index .dep "{{transformation}}" "int_transaction_eth_transfer" "helpers" "from" }} FINAL
WHERE block_number BETWEEN (SELECT min_block FROM block_range) AND (SELECT max_block FROM block_range)
GROUP BY day_start_date
SETTINGS parallel_distributed_insert_select = 0
