---
table: fct_block_access_list_daily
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
  - block_access_list
  - glamsterdam
  - eip7928
dependencies:
  - "{{transformation}}.int_block_access_list_parallelism"
  - "{{transformation}}.int_execution_block_by_date"
---
-- Daily EIP-7928 block access list shape: how many items the lists carry against the gas-limit cap, how much
-- of a block's transactions are free of write conflicts, with and without each sender's own nonce and balance
-- chain, and how much the largest transaction caps parallel
-- execution. See int_block_access_list_parallelism for what each per-block figure means.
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
    ),
    blocks AS (
        SELECT *
        FROM {{ index .dep "{{transformation}}" "int_block_access_list_parallelism" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN (SELECT min_block FROM block_range) AND (SELECT max_block FROM block_range)
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toDate(b.block_date_time) AS day_start_date,
    toUInt32(count()) AS block_count,
    sum(b.transaction_count) AS transaction_count,
    toUInt64(round(avg(b.bal_items))) AS avg_bal_items,
    toUInt64(round(quantile(0.50)(b.bal_items))) AS p50_bal_items,
    toUInt64(round(quantile(0.95)(b.bal_items))) AS p95_bal_items,
    max(b.bal_items) AS max_bal_items,
    round(max(b.bal_item_limit_used), 6) AS max_bal_item_limit_used,
    toUInt64(round(avg(b.account_count))) AS avg_account_count,
    toUInt64(round(avg(b.storage_slot_changed_count))) AS avg_storage_slot_changed_count,
    toUInt64(round(avg(b.storage_read_count))) AS avg_storage_read_count,
    round(avg(b.independent_transaction_share), 6) AS avg_independent_transaction_share,
    round(quantile(0.50)(b.independent_transaction_share), 6) AS p50_independent_transaction_share,
    round(quantile(0.05)(b.independent_transaction_share), 6) AS p05_independent_transaction_share,
    round(quantile(0.50)(b.cross_sender_independent_transaction_share), 6) AS p50_cross_sender_independent_transaction_share,
    round(quantile(0.50)(b.critical_path_share), 6) AS p50_critical_path_share,
    round(quantile(0.95)(b.critical_path_share), 6) AS p95_critical_path_share,
    max(b.hottest_key_writer_count) AS max_hottest_key_writer_count,
    max(b.hottest_storage_key_writer_count) AS max_hottest_storage_key_writer_count
FROM blocks AS b
GROUP BY day_start_date
SETTINGS parallel_distributed_insert_select = 0
