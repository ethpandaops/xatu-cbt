---
table: int_address_eth_balance_daily
type: incremental
interval:
  type: block
  max: 7200
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1m"
tags:
  - daily
  - execution
  - balance
dependencies:
  - "{{external}}.canonical_execution_balance_diffs"
  - "{{transformation}}.int_execution_block_by_date"
  # Not read here. fct_address_eth_balance_daily has slot intervals and reads these block-interval tables directly,
  # so it waits for the next day to appear in this table, and these dependencies make that mean they have reached it too.
  - "{{transformation}}.int_address_first_signed"
  - "{{transformation}}.int_address_eth_reward_by_block"
  - "{{transformation}}.int_contract_creation"
---
INSERT INTO
  `{{ .self.database }}`.`{{ .self.table }}`
WITH
    day_bounds AS (
        SELECT
            toDate(min(block_date_time)) AS min_day,
            toDate(max(block_date_time)) AS end_day
        FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN greatest({{ .bounds.start }}, 2) - 1 AND {{ .bounds.end }}
    ),
    day_blocks AS (
        SELECT block_number, toDateTime(block_date_time) AS block_time, toDate(block_date_time) AS day
        FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
        WHERE toDate(block_date_time) >= (SELECT min_day FROM day_bounds)
            AND toDate(block_date_time) <= (SELECT end_day FROM day_bounds)
            AND block_number BETWEEN 1 AND {{ .bounds.end }}
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    day AS day_start_date,
    address,
    opening.1 AS first_block_number,
    opening.2 AS first_block_date_time,
    opening.3 AS balance_before,
    closing.1 AS last_block_number,
    closing.2 AS last_block_date_time,
    closing.3 AS balance_after
FROM (
    SELECT
        b.day AS day,
        d.address AS address,
        argMin((toUInt32(d.block_number), b.block_time, d.from_value), (d.block_number, d.transaction_index, d.internal_index)) AS opening,
        argMax((toUInt32(d.block_number), b.block_time, d.to_value), (d.block_number, d.transaction_index, d.internal_index)) AS closing
    FROM {{ index .dep "{{external}}" "canonical_execution_balance_diffs" "helpers" "from" }} AS d
    GLOBAL INNER JOIN day_blocks AS b ON d.block_number = b.block_number
    WHERE d.block_number BETWEEN (SELECT min(block_number) FROM day_blocks) AND (SELECT max(block_number) FROM day_blocks)
        AND d.meta_network_name = '{{ .env.NETWORK }}'
    GROUP BY day, address
)
