---
table: fct_chainlink_price_daily
type: incremental
interval:
  type: block
  max: 50000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 10m"
tags:
  - daily
  - execution
  - chainlink
  - price
dependencies:
  - "{{transformation}}.int_chainlink_answer"
  - "{{transformation}}.int_chainlink_feed_aggregator"
  - "{{transformation}}.int_execution_block_by_date"
---
-- Open, high, low and close of each feed in CHAINLINK_PRICE_FEEDS ("name:proxy:decimals,...")
-- per UTC day of block time, from the answers of the aggregator behind the feed's proxy at
-- the time. Each run recomputes the whole days from the one holding the block before its
-- range up to, but not including, the day holding its last block.
INSERT INTO
  `{{ .self.database }}`.`{{ .self.table }}`
WITH
    feeds AS (
        SELECT
            splitByChar(':', entry)[1] AS feed,
            lower(splitByChar(':', entry)[2]) AS proxy,
            toUInt8(splitByChar(':', entry)[3]) AS decimals
        FROM (SELECT arrayJoin(splitByChar(',', '{{ default "" .env.CHAINLINK_PRICE_FEEDS }}')) AS entry)
        WHERE entry != ''
    ),
    day_bounds AS (
        SELECT
            toDate(min(block_date_time)) AS min_day,
            toDate(max(block_date_time)) AS end_day
        FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN greatest({{ .bounds.start }}, 2) - 1 AND {{ .bounds.end }}
    ),
    day_blocks AS (
        SELECT block_number, toDate(block_date_time) AS day
        FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN greatest({{ .bounds.start }}, 20001) - 20000 AND {{ .bounds.end }}
            AND toDate(block_date_time) >= (SELECT min_day FROM day_bounds)
            AND toDate(block_date_time) < (SELECT end_day FROM day_bounds)
    ),
    phases AS (
        SELECT
            proxy,
            aggregator,
            block_number AS from_block,
            leadInFrame(block_number, 1, toUInt32(4294967295)) OVER (
                PARTITION BY proxy
                ORDER BY block_number, transaction_index, internal_index
                ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING
            ) AS to_block
        FROM {{ index .dep "{{transformation}}" "int_chainlink_feed_aggregator" "helpers" "from" }} FINAL
        WHERE block_number <= {{ .bounds.end }}
    ),
    answers AS (
        SELECT
            b.day AS day,
            f.feed AS feed,
            f.decimals AS decimals,
            a.block_number AS block_number,
            a.transaction_index AS transaction_index,
            a.log_index AS log_index,
            a.answer AS answer
        FROM {{ index .dep "{{transformation}}" "int_chainlink_answer" "helpers" "from" }} AS a FINAL
        GLOBAL INNER JOIN day_blocks AS b ON a.block_number = b.block_number
        GLOBAL INNER JOIN phases AS p ON a.aggregator = p.aggregator
        GLOBAL INNER JOIN feeds AS f ON p.proxy = f.proxy
        WHERE a.block_number BETWEEN (SELECT min(block_number) FROM day_blocks) AND (SELECT max(block_number) FROM day_blocks)
            AND a.aggregator GLOBAL IN (SELECT aggregator FROM phases)
            AND a.block_number >= p.from_block
            AND a.block_number < p.to_block
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    day AS day_start_date,
    feed,
    toFloat64(argMin(answer, (block_number, transaction_index, log_index))) / pow(10, decimals) AS open,
    toFloat64(max(answer)) / pow(10, decimals) AS high,
    toFloat64(min(answer)) / pow(10, decimals) AS low,
    toFloat64(argMax(answer, (block_number, transaction_index, log_index))) / pow(10, decimals) AS close,
    toUInt32(count()) AS update_count
FROM answers
GROUP BY day, feed, decimals
