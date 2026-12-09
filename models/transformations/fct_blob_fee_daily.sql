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
---
-- Daily blob fees from the receipts: the blob gas price paid, what blobs cost against the execution fees of
-- the same transactions, how much headroom senders' fee caps left, and how many blob-carrying blocks were
-- under the EIP-7918 reserve price.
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
        FROM {{ index .dep "{{transformation}}" "int_transaction_blob_fee" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
    ),
    transactions AS (
        SELECT *
        FROM {{ index .dep "{{transformation}}" "int_transaction_blob_fee" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} - 7200 AND {{ .bounds.end }} + 7200
            AND toDate(block_date_time) BETWEEN (SELECT min_day FROM day_bounds) AND (SELECT max_day FROM day_bounds)
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toDate(t.block_date_time) AS day_start_date,
    toUInt32(uniqExact(t.block_number)) AS block_count,
    toUInt32(uniqExactIf(t.block_number, t.reserve_price_binding)) AS reserve_price_block_count,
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
