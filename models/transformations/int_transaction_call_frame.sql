---
table: int_transaction_call_frame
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
  - call
  - gas
dependencies:
  - "{{external}}.canonical_execution_transaction"
  - "{{external}}.canonical_execution_transaction_structlog_agg"
  - "{{external}}.canonical_execution_traces"
---
-- Aggregates structlog opcodes into per-call-frame records for transaction call tree analysis.
-- Each row represents one call frame within a transaction, with aggregated metrics.
--
-- This model includes ALL transactions:
--   - Transactions WITH structlogs: Full call frame hierarchy from EVM execution
--   - Transactions WITHOUT structlogs: Synthetic root frame (simple ETH transfers)
--
-- =============================================================================
-- DATA SOURCE: canonical_execution_transaction_structlog_agg
-- =============================================================================
--
-- This transformation uses the pre-aggregated structlog_agg table instead of
-- computing aggregations from raw structlogs. The structlog_agg table contains:
--
--   Summary rows (operation = ''):
--     - Frame-level metadata: call_type, target_address, depth
--     - Frame-level gas: gas (self), gas_cumulative (self + children)
--     - Root-only fields: gas_refund, intrinsic_gas
--
--   Per-opcode rows (operation != ''):
--     - Aggregated per (frame, opcode) combination
--     - Used by int_transaction_call_frame_opcode_gas transformation
--
-- This transformation only uses summary rows (operation = '').
--
-- =============================================================================
-- GAS MODEL EXPLANATION
-- =============================================================================
--
-- Transaction gas has three components, plus a floor:
--
-- Glamsterdam (Amsterdam on the execution layer) repriced most of them. structlog_agg's state_gas is NULL before
-- that fork, which is how this model tells which prices a transaction was charged.
--
--   1. INTRINSIC GAS (structlog_agg computes it from the transaction)
--      - Base cost: 21,000 gas. From Glamsterdam 12,000, and 3,000 for a call to another account plus
--        6,000 if it sends value (EIP-2780)
--      - Calldata: 4 gas/zero byte + 16 gas/non-zero byte
--      - Contract creation: +32,000 gas (if to_address is NULL), from Glamsterdam +12,000, and +2 gas per
--        initcode word (EIP-3860)
--      - Access list: 2,400/address + 1,900/storage key (EIP-2930), from Glamsterdam 4,180 + 4,048
--        (EIP-8038, EIP-7981)
--      - Authorizations: 25,000 each (EIP-7702), from Glamsterdam 7,816 (EIP-8037)
--
--   2. EVM EXECUTION GAS (this table - root frame's gas_cumulative)
--      - All opcode execution costs
--      - Includes CALL overhead and child frame gas
--      - For simple transfers: 0 (no EVM execution)
--      - From Glamsterdam, also what the transaction pays outside its opcodes: its authorizations, the
--        account it creates (183,600, so a simple transfer can have execution gas), loading a delegated
--        recipient's code, its code deposit, and a precompile it calls directly
--
--   3. GAS REFUND (from SSTORE operations clearing storage)
--      - Accumulated during execution
--      - Capped at 20% of total gas consumed (EIP-3529)
--
--   4. CALLDATA FLOOR (EIP-7623, from Prague)
--      - 21,000 + 10 * (zero bytes + 4 * non-zero bytes)
--      - From Glamsterdam, the intrinsic base for the kind of transaction (12,000 to itself, 15,000,
--        21,000 with value, 24,000 for a creation) + 64 * calldata bytes + 1,280 * access list addresses
--        + 2,048 * storage keys (EIP-2780, EIP-7976, EIP-7981)
--      - The receipt is charged at least this much:
--        receipt_gas_used = max(intrinsic_gas + gas_cumulative - min(gas_refund, (intrinsic_gas + gas_cumulative) / 5), calldata_floor_gas)
--
-- =============================================================================
-- CONTRACT CREATION CODE DEPOSIT COST, BEFORE GLAMSTERDAM
-- =============================================================================
--
-- For CREATE/CREATE2 transactions, there's an additional gas cost NOT captured
-- in structlog_agg: the CODE DEPOSIT COST (200 gas per byte of deployed bytecode).
--
-- This cost is a STATE TRANSITION charge applied when the constructor successfully
-- returns (RETURN opcode), not an opcode execution cost. The EVM charges it after
-- all opcodes complete, so debug_traceTransaction's structlog doesn't include it.
--
-- The structlog tracer reports opcode-by-opcode gas. Code deposit isn't an opcode -
-- it's charged as part of CREATE/CREATE2 result processing in the EVM state transition.
--
-- This transformation corrects for this by:
--   1. Detecting CREATE transactions (action_type = 'create' in traces)
--   2. Getting deployed bytecode from traces.result_code
--   3. Adding code_deposit = len(bytecode) * 200 to gas and gas_cumulative
--
-- From Glamsterdam structlog_agg's root row includes the deposit, so nothing is added.
--
-- =============================================================================
-- COLUMN DEFINITIONS
-- =============================================================================
--
--   gas:            Gas consumed by THIS frame only (excludes child frames).
--                   This is what flame graphs show as "self" gas.
--                   sum(gas) for all frames = total EVM execution gas.
--                   For simple transfers: 0 before Glamsterdam
--
--   gas_cumulative: Gas consumed by this frame AND all descendants.
--                   For root frame (call_frame_id=0), this is total EVM execution gas.
--                   Relationship: parent.gas_cumulative = parent.gas + sum(children.gas_cumulative)
--                   For simple transfers: 0 before Glamsterdam
--
--   state_gas:      The part of gas that is state gas (EIP-8037). NULL before Glamsterdam.
--
--   gas_refund:     Total accumulated refund for the transaction.
--                   Only populated for root frame (call_frame_id=0).
--                   Refund is applied once at transaction end, not per-frame.
--                   For simple transfers: NULL
--
--   intrinsic_gas:  Transaction intrinsic cost (only populated for root frame), as
--                   structlog_agg computes it from the transaction (see GAS MODEL above).
--                   For simple transfers without structlog_agg rows: receipt gas_used.
--
--   receipt_gas_used: Actual gas used from transaction receipt (only for root frame).
--                     This is the source of truth for "Total Gas Used" display.
--                     For successful txs: max(intrinsic + gas_cumulative - capped refund, calldata_floor_gas)
--                     For failed txs: all gas consumed (formula doesn't apply)
--
--   calldata_floor_gas: EIP-7623 calldata floor. Only populated for the root frame of
--                       blocks at or after PRAGUE_BLOCK_NUMBER (0, the default, for chains
--                       that start at Prague or later), NULL elsewhere. Follows the fork,
--                       see GAS MODEL above.
--
-- =============================================================================
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
-- =============================================================================
-- CTEs: Simple transfer identification via key exclusion pattern
-- =============================================================================

-- All transactions in the block range
all_transactions AS (
  SELECT
    block_number,
    transaction_hash,
    transaction_index,
    gas_used as receipt_gas_used,
    to_address,
    input,
    success,
    n_input_zero_bytes,
    n_input_nonzero_bytes
  FROM {{ index .dep "{{external}}" "canonical_execution_transaction" "helpers" "from" }}
  WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
    AND meta_network_name = '{{ .env.NETWORK }}'
),

-- =============================================================================
-- PART 1: Identify transactions without structlogs (simple transfers)
-- =============================================================================

structlog_tx_keys AS (
  -- Every write of a transaction has the same keys, so this needs no latest-write filter.
  SELECT DISTINCT block_number, transaction_hash
  FROM {{ index .dep "{{external}}" "canonical_execution_transaction_structlog_agg" "helpers" "from" }}
  WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
    AND meta_network_name = '{{ .env.NETWORK }}'
    AND operation = ''
),

simple_transfers AS (
  SELECT
    t.block_number,
    t.transaction_hash,
    t.transaction_index,
    t.receipt_gas_used,
    t.to_address,
    t.input,
    t.success,
    t.n_input_zero_bytes,
    t.n_input_nonzero_bytes
  FROM all_transactions t
  GLOBAL LEFT JOIN structlog_tx_keys s
    ON t.block_number = s.block_number
    AND t.transaction_hash = s.transaction_hash
  WHERE s.transaction_hash IS NULL  -- No structlog data
),

-- =============================================================================
-- PART 2: Process transactions WITH structlogs (GLOBAL LEFT ANY JOIN)
-- =============================================================================

structlog_frames AS (
  SELECT
    fromUnixTimestamp({{ .task.start }}) as updated_date_time,
    agg.block_number,
    agg.transaction_hash,
    agg.transaction_index,
    agg.call_frame_id,
    agg.parent_call_frame_id,
    agg.depth,
    -- For CREATE transactions at root, use result_address (the created contract)
    -- Otherwise use the normal target_address from structlog
    if(agg.call_frame_id = 0 AND tr.action_type = 'create',
       tr.result_address,
       agg.target_address) as target_address,
    -- For root frames: use 'CREATE' if it's a contract creation, else empty
    -- For non-root frames: use the call_type from structlog
    if(agg.call_frame_id = 0,
       if(tr.action_type = 'create', 'CREATE', ''),
       agg.call_type) as call_type,
    tr.function_selector,
    agg.opcode_count,
    agg.error_count,
    -- CODE DEPOSIT CORRECTION (see "CONTRACT CREATION CODE DEPOSIT COST" section above)
    -- For CREATE before Glamsterdam: add code_deposit = len(deployed_bytecode) * 200 to gas fields
    -- result_code is hex with '0x' prefix, so byte_count = (length - 2) / 2
    -- Cast to UInt64 to avoid Int64 promotion from subtraction
    if(agg.state_gas IS NULL AND agg.call_frame_id = 0 AND tr.action_type = 'create' AND tr.result_code IS NOT NULL AND length(tr.result_code) > 2,
       agg.gas + toUInt64(intDiv(length(tr.result_code) - 2, 2) * 200),
       agg.gas) as gas,
    if(agg.state_gas IS NULL AND agg.call_frame_id = 0 AND tr.action_type = 'create' AND tr.result_code IS NOT NULL AND length(tr.result_code) > 2,
       agg.gas_cumulative + toUInt64(intDiv(length(tr.result_code) - 2, 2) * 200),
       agg.gas_cumulative) as gas_cumulative,
    agg.gas_refund,
    if(agg.call_frame_id = 0, agg.intrinsic_gas, NULL) as intrinsic_gas,
    -- Receipt gas used from transaction table (only for root frame)
    if(agg.call_frame_id = 0, tx.receipt_gas_used, NULL) as receipt_gas_used,
    multiIf(
       agg.call_frame_id != 0, NULL,
       agg.state_gas IS NOT NULL, tx.glamsterdam_floor_gas,
       agg.block_number >= {{ default "0" .env.PRAGUE_BLOCK_NUMBER }},
       toUInt64(21000) + toUInt64(10) * (toUInt64(tx.n_input_zero_bytes) + toUInt64(4) * toUInt64(tx.n_input_nonzero_bytes)),
       NULL) as calldata_floor_gas,
    agg.state_gas
  FROM {{ index .dep "{{external}}" "canonical_execution_transaction_structlog_agg" "helpers" "from" }} agg
  -- GLOBAL LEFT ANY JOIN: evaluates subquery once, broadcasts result, uses first match only
  GLOBAL LEFT ANY JOIN (
    SELECT
      block_number,
      transaction_hash,
      toUInt32(internal_index - 1) as call_frame_id,
      substring(action_input, 1, 10) as function_selector,
      action_type,
      result_address,
      result_code
    FROM {{ index .dep "{{external}}" "canonical_execution_traces" "helpers" "from" }}
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
      AND meta_network_name = '{{ .env.NETWORK }}'
  ) tr
    ON agg.block_number = tr.block_number
    AND agg.transaction_hash = tr.transaction_hash
    AND tr.call_frame_id = agg.call_frame_id
  GLOBAL LEFT ANY JOIN (
    SELECT
      block_number,
      transaction_hash,
      gas_used as receipt_gas_used,
      n_input_zero_bytes,
      n_input_nonzero_bytes,
      -- EIP-2780 base, then 64 gas per byte of calldata (EIP-7976) and of the access list (EIP-7981)
      toUInt64(12000)
        + multiIf(
            to_address IS NULL, toUInt64(12000),
            lower(assumeNotNull(to_address)) = lower(from_address), toUInt64(0),
            value > 0, toUInt64(9000),
            toUInt64(3000))
        + toUInt64(64) * toUInt64(n_input_bytes)
        + toUInt64(1280) * toUInt64(ifNull(n_access_list_addresses, 0))
        + toUInt64(2048) * length(access_list_storage_keys) as glamsterdam_floor_gas
    FROM {{ index .dep "{{external}}" "canonical_execution_transaction" "helpers" "from" }}
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
      AND meta_network_name = '{{ .env.NETWORK }}'
  ) tx
    ON agg.block_number = tx.block_number
    AND agg.transaction_hash = tx.transaction_hash
  WHERE agg.block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
    AND agg.meta_network_name = '{{ .env.NETWORK }}'
    AND agg.operation = ''  -- Summary rows only
    -- A reprocessed transaction keeps its old rows beside the new ones until ClickHouse merges
    -- them, and the old write can hold frames the new one no longer has, which FINAL would keep.
    -- Every row of one write shares its updated_date_time, so only the latest write is read.
    AND (agg.block_number, agg.transaction_hash, agg.updated_date_time) GLOBAL IN (
      SELECT block_number, transaction_hash, max(updated_date_time)
      FROM {{ index .dep "{{external}}" "canonical_execution_transaction_structlog_agg" "helpers" "from" }}
      WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND operation = ''
        AND call_frame_id = 0
      GROUP BY block_number, transaction_hash
    )
),

-- =============================================================================
-- PART 3: Build synthetic root frames for simple transfers (no structlogs), at the prices before Glamsterdam:
-- execution-processor has written a root row for these since long before the fork
-- =============================================================================

simple_transfer_frames AS (
  SELECT
    fromUnixTimestamp({{ .task.start }}) as updated_date_time,
    st.block_number,
    st.transaction_hash,
    st.transaction_index,
    toUInt32(0) as call_frame_id,
    CAST(NULL AS Nullable(UInt32)) as parent_call_frame_id,
    toUInt32(0) as depth,
    st.to_address as target_address,
    '' as call_type,
    -- Function selector from input (first 10 chars = '0x' + 4 bytes)
    -- For pure ETH transfers, input is '0x' or empty, so this will be NULL/empty
    if(
      st.input IS NOT NULL AND length(st.input) >= 10,
      substring(st.input, 1, 10),
      NULL
    ) as function_selector,
    toUInt64(0) as opcode_count,
    -- If transaction failed (success=false), count as 1 error
    toUInt64(if(st.success, 0, 1)) as error_count,
    -- No EVM execution for simple transfers
    toUInt64(0) as gas,
    toUInt64(0) as gas_cumulative,
    -- No refund for simple transfers
    CAST(NULL AS Nullable(UInt64)) as gas_refund,
    -- For simple transfers, all gas is intrinsic (only if success)
    if(st.success, toUInt64(st.receipt_gas_used), NULL) as intrinsic_gas,
    -- Receipt gas used (always populated for root frame)
    toUInt64(st.receipt_gas_used) as receipt_gas_used,
    if(st.block_number >= {{ default "0" .env.PRAGUE_BLOCK_NUMBER }},
       toUInt64(21000) + toUInt64(10) * (toUInt64(st.n_input_zero_bytes) + toUInt64(4) * toUInt64(st.n_input_nonzero_bytes)),
       NULL) as calldata_floor_gas,
    CAST(NULL AS Nullable(UInt64)) as state_gas
  FROM simple_transfers st
)

-- =============================================================================
-- COMBINE: All call frames from structlogs + synthetic frames for simple transfers
-- =============================================================================

SELECT * FROM structlog_frames
UNION ALL
SELECT * FROM simple_transfer_frames
SETTINGS
  max_bytes_before_external_group_by = 10000000000,
  distributed_aggregation_memory_efficient = 1;
