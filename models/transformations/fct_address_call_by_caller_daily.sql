---
table: fct_address_call_by_caller_daily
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
  - "{{transformation}}.int_execution_block_by_date"
---
-- Calls to every address per UTC day, caller and call type, at any depth: who calls an address and how, how many
-- transactions made those calls, and the last block that did. caller_address is the trace's from address, the
-- execution context, so a proxy appears as the caller of its implementation (by DELEGATECALL) and as the caller
-- of whatever that implementation calls. A transaction that calls the address directly counts as a CALL from its
-- sender. Traces hold a call into a precompile only when a transaction is sent straight to one or the call carries
-- value (int_block_precompile_call has every call made inside a transaction, so those with value are in both).
--
-- Transaction counts do not add up across callers or call types: one transaction can reach the same address from
-- several callers. fct_address_call_daily has the per-address counts. Traces are read with FINAL, since older
-- blocks hold earlier ingests of the same traces. Calls that reverted count too.
--
-- Each run recomputes every day its bounds touch, over the whole day, so a day split across runs is complete
-- once its last run has finished, and the latest run's rows replace the earlier ones.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    -- Read by block number from canonical_execution_block, since int_execution_block_by_date is sorted by time.
    (
        SELECT (toDate(min(block_date_time)), toDate(max(block_date_time)))
        FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND block_number > 0
            AND meta_network_name = '{{ .env.NETWORK }}'
    ) AS days,
-- Every block of those days. int_execution_block_by_date only covers ranges whose blocks are all present, so a
-- day is never computed from a block table that still has holes.
day_blocks AS (
    SELECT block_number, toDate(block_date_time) AS day_start_date
    FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
    WHERE block_date_time >= toDateTime(days.1)
        AND block_date_time < toDateTime(days.2 + 1)
        AND block_number > 0
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    b.day_start_date AS day_start_date,
    t.address AS address,
    t.caller_address AS caller_address,
    t.call_type AS call_type,
    toUInt32(uniqExact(t.block_number, t.transaction_index)) AS transaction_count,
    toUInt32(count()) AS call_count,
    max(t.block_number) AS last_block_number
FROM (
    SELECT
        block_number,
        transaction_index,
        assumeNotNull(action_to) AS address,
        action_from AS caller_address,
        upper(replaceAll(action_call_type, '_', '')) AS call_type
    FROM {{ index .dep "{{external}}" "canonical_execution_traces" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN (SELECT min(block_number) FROM day_blocks) AND (SELECT max(block_number) FROM day_blocks)
        AND action_type = 'call'
        AND action_to IS NOT NULL
        AND meta_network_name = '{{ .env.NETWORK }}'
) AS t
GLOBAL INNER JOIN day_blocks AS b ON t.block_number = b.block_number
GROUP BY day_start_date, address, caller_address, call_type
SETTINGS
    max_bytes_before_external_group_by = 10000000000,
    distributed_aggregation_memory_efficient = 1
