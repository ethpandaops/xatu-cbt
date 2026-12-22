---
table: int_transaction_resource_gas
type: incremental
interval:
  type: block
  max: 1000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 10s"
  backfill: "@every 30s"
tags:
  - execution
  - gas
  - resource
dependencies:
  - "{{transformation}}.int_transaction_call_frame_opcode_resource_gas"
  - "{{transformation}}.int_transaction_call_frame"
  - "{{external}}.canonical_execution_transaction"
---
-- Per-transaction resource gas totals.
--
-- Combines three gas sources:
--   1. Opcode resources  - SUM from per-opcode resource decomposition
--   2. Precompile gas    - Synthetic frames with opcode_count=0 (all Compute)
--   3. Intrinsic gas     - Decomposed into resource categories using fixed constants
--
-- =============================================================================
-- INTRINSIC GAS DECOMPOSITION
-- =============================================================================
--
-- Base cost decomposition (from researcher's model):
--
--   Regular tx (21,000 base):
--     Compute=8500, History=6500, Access=300, Block Size=5700
--
--   Contract creation tx (53,000 base):
--     Compute=9500, History=13200, State Growth=21800, Access=2800, Block Size=5700
--
-- Calldata cost decomposition (per byte):
--   Zero byte (4 gas):     History=0.5, Block Size=3.5
--   Nonzero byte (16 gas): History=5,   Block Size=11
--
-- Since History has fractional per-byte costs (0.5 for zero bytes), we use
-- batch rounding: intDiv(n_zero * 1 + n_nonzero * 10, 2) to get an integer
-- History cost. Block Size absorbs the rounding residual as the remainder.
-- This keeps all columns UInt64 while preserving exact calldata totals.
--
-- Access list cost: all to Address Access. xatu does not store access lists, so the
-- cost is what is left of intrinsic_gas, which structlog_agg computes from the
-- transaction, after the base, calldata and initcode word costs. For EIP-7702
-- transactions this also holds 25,000 gas per authorization.
-- EIP-3860 initcode word cost: all to Compute.
--
-- From Glamsterdam (the root frame's state_gas is not NULL) the base is 12,000 (EIP-2780), split in the same
-- proportions as the 21,000:
--     Compute=4857, History=3714, Access=172, Block Size=3257
-- What is left of intrinsic_gas is still all Address Access. It now also holds the charges for the recipient:
-- 3,000 for a call, 6,000 more with value, and 12,000 for a contract creation (EIP-8038).
--
-- Glamsterdam also charges for things outside both intrinsic gas and opcodes, in the root frame's gas. Their state
-- gas (a created account, an authorization's delegation, the code deposit) is State Growth. The rest is Address
-- Access (writing an authority, loading delegated code), or Compute for a creation (hashing its code) and
-- for a transaction sent straight to a precompile.
--
-- A transaction without a trace has its receipt's gas as intrinsic gas and no state gas. From Glamsterdam that can be
-- less than the 21,000 taken off it, so what is left stops at 0 instead of wrapping.
--
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH

-- Gas in the root frame that neither its opcodes nor a precompile they called used
toUInt64(greatest(toInt64(i.gas_cumulative) - toInt64(coalesce(o.total_opcode_gas, toUInt64(0)))
    - toInt64(coalesce(p.gas, toUInt64(0))), 0)) AS outside_gas,
-- ...and the part of it that is not state gas, from Glamsterdam
if(i.is_glamsterdam,
    toUInt64(greatest(toInt64(outside_gas) + toInt64(coalesce(o.gas_state_growth, toUInt64(0)))
        - toInt64(coalesce(s.gas, toUInt64(0))), 0)),
    toUInt64(0)) AS outside_execution_gas,

-- =============================================================================
-- CTE 1: Opcode-level resource totals per transaction
-- =============================================================================
opcode_resources AS (
    SELECT
        block_number,
        transaction_hash,
        sum(gas) AS total_opcode_gas,
        sum(gas_compute) AS gas_compute,
        sum(gas_memory) AS gas_memory,
        sum(gas_address_access) AS gas_address_access,
        sum(gas_state_growth) AS gas_state_growth,
        sum(gas_history) AS gas_history,
        sum(gas_bloom_topics) AS gas_bloom_topics,
        sum(gas_block_size) AS gas_block_size
    FROM {{ index .dep "{{transformation}}" "int_transaction_call_frame_opcode_resource_gas" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
    GROUP BY block_number, transaction_hash
),

-- =============================================================================
-- CTE 2: Precompile gas per transaction (synthetic frames → all Compute)
-- =============================================================================
precompile_gas AS (
    SELECT
        block_number,
        transaction_hash,
        sum(gas) AS gas
    FROM {{ index .dep "{{transformation}}" "int_transaction_call_frame" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND opcode_count = 0
        AND (call_frame_id != 0 OR state_gas IS NULL)  -- From Glamsterdam a root frame also has charges of its own
    GROUP BY block_number, transaction_hash
    HAVING gas > 0
),

-- =============================================================================
-- CTE 3: Intrinsic gas decomposition from root frames + transaction data
-- =============================================================================
intrinsic AS (
    SELECT
        cf.block_number,
        cf.transaction_hash,
        cf.transaction_index,
        cf.intrinsic_gas,
        cf.gas_cumulative,
        cf.gas_refund,
        cf.state_gas IS NOT NULL AS is_glamsterdam,
        tx.to_address,
        tx.n_input_zero_bytes,
        tx.n_input_nonzero_bytes,
        -- Is this a contract creation transaction?
        tx.to_address IS NULL AS is_create,
        -- Input data gas cost
        toUInt64(tx.n_input_zero_bytes) * toUInt64(4)
            + toUInt64(tx.n_input_nonzero_bytes) * toUInt64(16) AS input_data_cost,
        -- 0x01 to 0x1ff covers every precompile (0x100 is P256VERIFY)
        ifNull(lower(tx.to_address) BETWEEN '0x0000000000000000000000000000000000000001'
            AND '0x00000000000000000000000000000000000001ff', 0) AS is_precompile_call,
        -- Base cost (21000 regular, 53000 contract creation, 12000 from Glamsterdam)
        multiIf(is_glamsterdam, toUInt64(12000), tx.to_address IS NULL, toUInt64(53000), toUInt64(21000)) AS base_cost,
        -- EIP-3860 initcode word cost for CREATE transactions
        -- 2 gas per 32-byte word of input, ceil(input_length / 32)
        if(tx.to_address IS NULL AND tx.n_input_bytes > 0,
            toUInt64(2) * toUInt64(intDiv(toUInt64(tx.n_input_bytes) + 31, 32)),
            toUInt64(0)) AS initcode_word_cost,
        -- Input length for EIP-3860
        tx.n_input_bytes
    FROM {{ index .dep "{{transformation}}" "int_transaction_call_frame" "helpers" "from" }} AS cf FINAL
    GLOBAL LEFT ANY JOIN (
        SELECT
            block_number,
            transaction_hash,
            to_address,
            n_input_bytes,
            n_input_zero_bytes,
            n_input_nonzero_bytes
        FROM {{ index .dep "{{external}}" "canonical_execution_transaction" "helpers" "from" }}
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
    ) tx
        ON cf.block_number = tx.block_number
        AND cf.transaction_hash = tx.transaction_hash
    WHERE cf.block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND cf.call_frame_id = 0  -- Root frame only
        AND cf.intrinsic_gas IS NOT NULL
),

-- =============================================================================
-- CTE 4: State gas per transaction, from Glamsterdam: its opcodes' and what it paid outside them
-- =============================================================================
transaction_state_gas AS (
    SELECT
        block_number,
        transaction_hash,
        sum(state_gas) AS gas
    FROM {{ index .dep "{{transformation}}" "int_transaction_call_frame" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND state_gas > 0
    GROUP BY block_number, transaction_hash
)

-- =============================================================================
-- FINAL: Combine all sources
-- =============================================================================
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    i.block_number,
    i.transaction_hash,
    i.transaction_index,

    -- gas_compute: opcode compute + precompile gas + intrinsic compute + initcode word cost
    coalesce(o.gas_compute, toUInt64(0))
        + coalesce(p.gas, toUInt64(0))
        + multiIf(i.is_glamsterdam, toUInt64(4857), i.is_create, toUInt64(9500), toUInt64(8500))
        + i.initcode_word_cost
        + if(i.is_create OR i.is_precompile_call, outside_execution_gas, toUInt64(0))
        AS gas_compute,

    -- gas_memory: opcode memory only (no intrinsic memory component)
    coalesce(o.gas_memory, toUInt64(0)) AS gas_memory,

    -- gas_address_access: opcode access + intrinsic access + access list cost
    -- Access list cost (+ EIP-7702 authorizations) = intrinsic_gas - base_cost - input_data_cost - initcode_word_cost
    coalesce(o.gas_address_access, toUInt64(0))
        + multiIf(i.is_glamsterdam, toUInt64(172), i.is_create, toUInt64(2800), toUInt64(300))
        + if(i.is_create OR i.is_precompile_call, toUInt64(0), outside_execution_gas)
        + toUInt64(greatest(toInt64(i.intrinsic_gas) - toInt64(i.base_cost) - toInt64(i.input_data_cost)
            - toInt64(i.initcode_word_cost), 0))
        AS gas_address_access,

    -- gas_state_growth: opcode state + intrinsic state (CREATE only) + code deposit
    -- Code deposit (200 gas/byte of deployed code) is charged post-execution for
    -- CREATE txs. Computed as residual: gas_cumulative - opcode_gas - precompile_gas.
    -- From Glamsterdam: the transaction's state gas.
    if(i.is_glamsterdam,
        coalesce(s.gas, toUInt64(0)),
        coalesce(o.gas_state_growth, toUInt64(0))
            + if(i.is_create, toUInt64(21800) + outside_gas, toUInt64(0)))
        AS gas_state_growth,

    -- gas_history: opcode history + intrinsic history + calldata history
    -- Calldata history uses batch rounding: intDiv(n_zero * 1 + n_nonzero * 10, 2)
    coalesce(o.gas_history, toUInt64(0))
        + multiIf(i.is_glamsterdam, toUInt64(3714), i.is_create, toUInt64(13200), toUInt64(6500))
        + toUInt64(intDiv(
            toUInt64(i.n_input_zero_bytes) * toUInt64(1)
                + toUInt64(i.n_input_nonzero_bytes) * toUInt64(10),
            2))
        AS gas_history,

    -- gas_bloom_topics: opcode bloom only
    coalesce(o.gas_bloom_topics, toUInt64(0)) AS gas_bloom_topics,

    -- gas_block_size: intrinsic block size + calldata block size
    -- Calldata block size = input_data_cost - history_calldata (absorbs rounding residual)
    if(i.is_glamsterdam, toUInt64(3257), toUInt64(5700))
        + toUInt64(i.input_data_cost
            - toUInt64(intDiv(
                toUInt64(i.n_input_zero_bytes) * toUInt64(1)
                    + toUInt64(i.n_input_nonzero_bytes) * toUInt64(10),
                2)))
        AS gas_block_size,

    -- gas_refund
    coalesce(i.gas_refund, toUInt64(0)) AS gas_refund,

    '{{ .env.NETWORK }}' AS meta_network_name

FROM intrinsic i
GLOBAL LEFT JOIN opcode_resources o
    ON i.block_number = o.block_number
    AND i.transaction_hash = o.transaction_hash
GLOBAL LEFT JOIN precompile_gas p
    ON i.block_number = p.block_number
    AND i.transaction_hash = p.transaction_hash
GLOBAL LEFT JOIN transaction_state_gas s
    ON i.block_number = s.block_number
    AND i.transaction_hash = s.transaction_hash
SETTINGS
    max_threads = 8,
    max_bytes_before_external_group_by = 10000000000,
    distributed_aggregation_memory_efficient = 1;
