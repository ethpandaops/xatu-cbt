---
table: fct_blob_fee_by_submitter_daily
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
-- Daily blob fees per submitter, the address that sent the blob transactions. dim_block_blob_submitter names
-- the known submitters, such as rollups, by address.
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
    lower(from_address) AS submitter_address,
    toUInt32(count()) AS blob_transaction_count,
    sum(t.blob_count) AS blob_count,
    sum(t.blob_fee) AS blob_fee,
    sum(t.execution_fee) AS execution_fee,
    toUInt64(round(avg(t.blob_gas_price))) AS avg_blob_gas_price,
    round(quantile(0.50)(t.fee_cap_headroom), 4) AS p50_fee_cap_headroom,
    round(min(t.fee_cap_headroom), 4) AS min_fee_cap_headroom
FROM transactions AS t
GROUP BY day_start_date, submitter_address
SETTINGS parallel_distributed_insert_select = 0
