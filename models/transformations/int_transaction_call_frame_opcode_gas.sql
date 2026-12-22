---
table: int_transaction_call_frame_opcode_gas
type: incremental
interval:
  type: block
  max: 500
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 10s"
  backfill: "@every 30s"
tags:
  - execution
  - opcode
  - gas
  - call_frame
dependencies:
  - "{{external}}.canonical_execution_transaction_structlog_agg"
---
-- Aggregates opcode execution data per call frame within transactions.
-- This enables per-frame opcode breakdown, answering "which opcodes did frame N execute?"
--
-- =============================================================================
-- DATA SOURCE: canonical_execution_transaction_structlog_agg
-- =============================================================================
--
-- This transformation uses the pre-aggregated structlog_agg table which already
-- contains per-opcode aggregations at the call frame level. The per-opcode rows
-- have operation != '' and contain:
--
--   - opcode_count: Number of times this opcode was executed in this frame
--   - gas: SUM(gas_self) - excludes child frame gas for CALL/CREATE opcodes
--   - gas_cumulative: SUM(gas_used) - includes child frame gas for CALL/CREATE
--   - error_count: Number of errors for this opcode in this frame
--
-- This is a direct SELECT (no aggregation needed) since structlog_agg already
-- contains the per-(frame, opcode) aggregated data.
--
-- =============================================================================
-- GAS METRICS
-- =============================================================================
--
-- Two gas metrics are provided:
--   gas:            Primary metric. sum(gas) = frame's executed gas (no double counting).
--                   Uses gas_self which excludes child frame gas for CALL/CREATE opcodes.
--   gas_cumulative: For CALL opcodes: includes descendant gas. For others: same as gas.
--
-- state_gas is the part of gas that is state gas (EIP-8037, from Glamsterdam). It is NULL before the fork,
-- which is how the models that read this table tell which gas prices a row was charged.
--
-- Use cases:
--   - Dive into a specific call frame to see its opcode composition
--   - Compare opcode usage across different frames in a transaction
--   - Identify which frame is responsible for expensive operations
--
-- Example query:
--   SELECT opcode, count, gas
--   FROM int_transaction_call_frame_opcode_gas
--   WHERE transaction_hash = '0x...' AND call_frame_id = 15
--   ORDER BY gas DESC
--
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    block_number,
    transaction_hash,
    transaction_index,
    call_frame_id,
    operation AS opcode,
    opcode_count AS count,
    gas,
    gas_cumulative,
    memory_words_sum_before,
    memory_words_sum_after,
    memory_words_sq_sum_before,
    memory_words_sq_sum_after,
    memory_expansion_gas,
    cold_access_count,
    error_count,
    meta_network_name,
    state_gas
FROM {{ index .dep "{{external}}" "canonical_execution_transaction_structlog_agg" "helpers" "from" }} AS agg
WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
    AND meta_network_name = '{{ .env.NETWORK }}'
    AND operation != ''  -- Per-opcode rows only (exclude frame summary rows)
    -- A reprocessed transaction keeps its old rows beside the new ones until ClickHouse merges
    -- them. Every row of one write shares its updated_date_time, so only the latest write is read.
    AND (agg.block_number, agg.transaction_hash, agg.updated_date_time) GLOBAL IN (
        SELECT block_number, transaction_hash, max(updated_date_time)
        FROM {{ index .dep "{{external}}" "canonical_execution_transaction_structlog_agg" "helpers" "from" }}
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND operation != ''
            AND call_frame_id = 0
        GROUP BY block_number, transaction_hash
    )
SETTINGS
    max_threads = 8,
    do_not_merge_across_partitions_select_final = 1;
