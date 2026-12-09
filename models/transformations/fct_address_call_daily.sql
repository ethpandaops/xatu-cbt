---
table: fct_address_call_daily
type: incremental
interval:
  type: block
  max: 7200
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1h"
  backfill: "@every 30s"
tags:
  - daily
  - execution
  - call
dependencies:
  - "{{external}}.canonical_execution_traces"
  - "{{external}}.canonical_execution_block"
---
-- Calls to every address per UTC day and call type, at any depth: how many transactions called it, how many
-- calls they made, and the last block that called it. A transaction that calls the address directly counts as a
-- CALL. Calls into precompiles are not in the traces (int_block_precompile_call has them).
--
-- Transaction counts do not add up across call types, since one transaction can both CALL and STATICCALL an
-- address, so each address also gets a row with an empty call_type that counts every call type together. Counts
-- add up across days, since a transaction sits in one block.
--
-- Traces can hold a row more than once, so calls and transactions are counted distinct.
--
-- Each run recomputes every day its bounds touch, over the whole day, so a day split across runs is complete
-- once its last run has finished, and the latest run's rows replace the earlier ones.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    (
        SELECT (toDate(min(block_date_time)), toDate(max(block_date_time)))
        FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND block_number > 0
            AND meta_network_name = '{{ .env.NETWORK }}'
    ) AS days,
-- Every block of those days. A day holds fewer than 50,000 blocks on any network.
day_blocks AS (
    SELECT block_number, toDate(block_date_time) AS day_start_date
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN greatest({{ .bounds.start }}, 50000) - 50000 AND {{ .bounds.end }} + 50000
        AND block_number > 0
        AND toDate(block_date_time) BETWEEN days.1 AND days.2
        AND meta_network_name = '{{ .env.NETWORK }}'
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    b.day_start_date AS day_start_date,
    t.address AS address,
    if(grouping(t.call_type) = 1, '', t.call_type) AS call_type,
    toUInt32(uniqExact(t.block_number, t.transaction_index)) AS transaction_count,
    toUInt32(uniqExact(t.block_number, t.transaction_index, t.internal_index)) AS call_count,
    max(t.block_number) AS last_block_number
FROM (
    SELECT
        block_number,
        transaction_index,
        internal_index,
        assumeNotNull(action_to) AS address,
        upper(replaceAll(action_call_type, '_', '')) AS call_type
    FROM {{ index .dep "{{external}}" "canonical_execution_traces" "helpers" "from" }}
    WHERE block_number BETWEEN (SELECT min(block_number) FROM day_blocks) AND (SELECT max(block_number) FROM day_blocks)
        AND action_type = 'call'
        AND action_to IS NOT NULL
        AND meta_network_name = '{{ .env.NETWORK }}'
) AS t
GLOBAL INNER JOIN day_blocks AS b ON t.block_number = b.block_number
GROUP BY GROUPING SETS ((day_start_date, address, t.call_type), (day_start_date, address))
SETTINGS
    max_bytes_before_external_group_by = 10000000000,
    distributed_aggregation_memory_efficient = 1
