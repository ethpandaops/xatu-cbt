---
table: fct_blob_fee_daily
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
  - blob
  - fee
dependencies:
  - "{{transformation}}.int_transaction_blob_fee"
  - "{{transformation}}.int_execution_block_by_date"
---
-- Daily blob fees from the receipts: the blob gas price paid, what blobs cost against the execution fees of
-- the same transactions, how much headroom senders' fee caps left, and how many blob-carrying blocks had a
-- blob base fee below the EIP-7918 reserve price.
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
    transactions AS (
        SELECT *
        FROM {{ index .dep "{{transformation}}" "int_transaction_blob_fee" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN (SELECT min_block FROM block_range) AND (SELECT max_block FROM block_range)
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toDate(t.block_date_time) AS day_start_date,
    toUInt32(uniqExact(t.block_number)) AS block_count,
    toUInt32(uniqExactIf(t.block_number, t.blob_fee_below_reserve)) AS below_reserve_block_count,
    toUInt32(count()) AS blob_transaction_count,
    sum(t.blob_count) AS blob_count,
    toUInt32(uniqExact(t.from_address)) AS sender_count,
    min(t.blob_gas_price) AS min_blob_gas_price,
    toUInt64(round(quantile(0.50)(t.blob_gas_price))) AS p50_blob_gas_price,
    toUInt64(round(quantile(0.95)(t.blob_gas_price))) AS p95_blob_gas_price,
    max(t.blob_gas_price) AS max_blob_gas_price,
    sum(t.blob_fee) AS blob_fee,
    sum(t.execution_fee) AS execution_fee,
    round(quantile(0.50)(t.fee_cap_headroom), 4) AS p50_fee_cap_headroom,
    round(quantile(0.05)(t.fee_cap_headroom), 4) AS p05_fee_cap_headroom
FROM transactions AS t
GROUP BY day_start_date
SETTINGS parallel_distributed_insert_select = 0
