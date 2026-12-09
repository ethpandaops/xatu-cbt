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
---
-- Daily EIP-7928 block access list shape: how many items the lists carry against the gas-limit cap, how much
-- of a block's transactions are free of write conflicts, and how much the largest transaction caps parallel
-- execution. See int_block_access_list_parallelism for what each per-block figure means.
--
-- The block range is widened to the whole days it touches, so the day at the head is rewritten with its later
-- blocks and the ReplacingMergeTree keeps the latest row. A day holds at most 7200 blocks, which bounds the
-- block numbers read around the range.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    day_bounds AS (
        SELECT
            toDate(min(block_date_time)) AS min_day,
            toDate(max(block_date_time)) AS max_day
        FROM {{ index .dep "{{transformation}}" "int_block_access_list_parallelism" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
    ),
    blocks AS (
        SELECT *
        FROM {{ index .dep "{{transformation}}" "int_block_access_list_parallelism" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} - 7200 AND {{ .bounds.end }} + 7200
            AND toDate(block_date_time) BETWEEN (SELECT min_day FROM day_bounds) AND (SELECT max_day FROM day_bounds)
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
    round(quantile(0.50)(b.critical_path_share), 6) AS p50_critical_path_share,
    round(quantile(0.95)(b.critical_path_share), 6) AS p95_critical_path_share,
    max(b.hottest_key_writer_count) AS max_hottest_key_writer_count
FROM blocks AS b
GROUP BY day_start_date
SETTINGS parallel_distributed_insert_select = 0
