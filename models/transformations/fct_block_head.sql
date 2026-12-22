---
table: fct_block_head
type: incremental
interval:
  type: slot
  max: 50000
schedules:
  forwardfill: "@every 5s"
  backfill: "@every 30s"
tags:
  - slot
  - block
  - proposer
  - head
dependencies:
  - "{{external}}.beacon_api_eth_v2_beacon_block"
  # Gloas payload sources: the revealed payload's hash and what execution clients ran for it. The block is in the group
  # too, so the range starts with the blocks: some networks' block events start later, and CBT backfills a model without
  # end when its range starts after the coverage it already has.
  - - "{{external}}.beacon_api_eth_v2_beacon_block"
    - "{{external}}.beacon_api_eth_v1_events_execution_payload"
    - "{{external}}.execution_engine_new_payload"
    - "{{external}}.beacon_api_eth_v1_events_block"
---
INSERT INTO
  `{{ .self.database }}`.`{{ .self.table }}`
WITH
-- From Gloas (ePBS) a beacon block carries a bid instead of its execution payload, so its payload columns come from
-- the payload revealed for it. The execution_payload SSE events map a block root to the payload's hash, and
-- engine_newPayload has what that hash executed to. Both are empty before Gloas, where they contribute nothing.
--
-- A revealed payload can still be left out of the chain, when the next block builds on its parent instead. That shows
-- once a payload with the same parent is itself built on, about two slots later, so each run reads an epoch either
-- side of its range and writes the Gloas blocks of the epoch before it again.
payload_events AS (
    SELECT
        block_root,
        any(block_hash) AS payload_block_hash
    FROM {{ index .dep "{{external}}" "beacon_api_eth_v1_events_execution_payload" "helpers" "from" }}
    WHERE meta_network_name = '{{ .env.NETWORK }}'
        AND slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) - INTERVAL 384 SECOND
            AND fromUnixTimestamp({{ .bounds.end }}) + INTERVAL 384 SECOND
        AND block_hash != ''
    GROUP BY block_root
),
executed_payloads AS (
    SELECT
        toString(block_hash) AS block_hash,
        toString(any(parent_hash)) AS parent_hash,
        any(block_number) AS block_number,
        any(gas_limit) AS gas_limit,
        any(gas_used) AS gas_used,
        any(tx_count) AS transactions_count,
        -- GAS_PER_BLOB = 2**17
        toUInt64(any(blob_count)) * 131072 AS blob_gas_used
    FROM {{ index .dep "{{external}}" "execution_engine_new_payload" "helpers" "from" }}
    WHERE meta_network_name = '{{ .env.NETWORK }}'
        AND event_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) - INTERVAL 384 SECOND
            AND fromUnixTimestamp({{ .bounds.end }}) + INTERVAL 396 SECOND
        AND status = 'VALID'
        AND (SELECT count() FROM payload_events) > 0
    GROUP BY block_hash
),
-- Payloads the chain built on
extended_payloads AS (
    SELECT block_hash, parent_hash
    FROM executed_payloads
    WHERE block_hash IN (SELECT parent_hash FROM executed_payloads)
),
payloads AS (
    SELECT *
    FROM executed_payloads
    WHERE block_hash IN (SELECT block_hash FROM extended_payloads)
        OR parent_hash NOT IN (SELECT parent_hash FROM extended_payloads)
)
SELECT
    fromUnixTimestamp({{ .task.start }}) as updated_date_time,
    argMax(slot, bb.updated_date_time) AS slot,
    slot_start_date_time,
    argMax(epoch, bb.updated_date_time) AS epoch,
    argMax(epoch_start_date_time, bb.updated_date_time) AS epoch_start_date_time,
    bb.block_root AS block_root,
    argMax(block_version, bb.updated_date_time) AS block_version,
    argMax(block_total_bytes, bb.updated_date_time) AS block_total_bytes,
    argMax(block_total_bytes_compressed, bb.updated_date_time) AS block_total_bytes_compressed,
    argMax(parent_root, bb.updated_date_time) AS parent_root,
    argMax(state_root, bb.updated_date_time) AS state_root,
    argMax(proposer_index, bb.updated_date_time) AS proposer_index,
    argMax(eth1_data_block_hash, bb.updated_date_time) AS eth1_data_block_hash,
    argMax(eth1_data_deposit_root, bb.updated_date_time) AS eth1_data_deposit_root,
    -- The hash of the payload revealed for a Gloas block, whether or not the chain kept it: engine_newPayload timings
    -- find their block by it
    coalesce(nullif(argMax(bb.execution_payload_block_hash, bb.updated_date_time), ''), any(pe.payload_block_hash), '') AS execution_payload_block_hash,
    coalesce(argMax(execution_payload_block_number, bb.updated_date_time), any(p.block_number)) AS execution_payload_block_number,
    argMax(execution_payload_fee_recipient, bb.updated_date_time) AS execution_payload_fee_recipient,
    argMax(execution_payload_base_fee_per_gas, bb.updated_date_time) AS execution_payload_base_fee_per_gas,
    coalesce(argMax(execution_payload_blob_gas_used, bb.updated_date_time), any(p.blob_gas_used)) AS execution_payload_blob_gas_used,
    argMax(execution_payload_excess_blob_gas, bb.updated_date_time) AS execution_payload_excess_blob_gas,
    coalesce(argMax(execution_payload_gas_limit, bb.updated_date_time), any(p.gas_limit)) AS execution_payload_gas_limit,
    coalesce(argMax(execution_payload_gas_used, bb.updated_date_time), any(p.gas_used)) AS execution_payload_gas_used,
    argMax(execution_payload_state_root, bb.updated_date_time) AS execution_payload_state_root,
    coalesce(nullif(argMax(execution_payload_parent_hash, bb.updated_date_time), ''), any(p.parent_hash), '') AS execution_payload_parent_hash,
    -- Some sentry versions recorded 0 transactions and 0 bytes for blocks that have them, so only a row with transactions,
    -- or of a block that used no gas, has counted them
    coalesce(argMaxIf(execution_payload_transactions_count, bb.updated_date_time, bb.execution_payload_transactions_count > 0 OR bb.execution_payload_gas_used = 0), any(p.transactions_count)) AS execution_payload_transactions_count,
    argMaxIf(execution_payload_transactions_total_bytes, bb.updated_date_time, bb.execution_payload_transactions_count > 0 OR bb.execution_payload_gas_used = 0) AS execution_payload_transactions_total_bytes,
    argMaxIf(execution_payload_transactions_total_bytes_compressed, bb.updated_date_time, bb.execution_payload_transactions_count > 0 OR bb.execution_payload_gas_used = 0) AS execution_payload_transactions_total_bytes_compressed
FROM {{ index .dep "{{external}}" "beacon_api_eth_v2_beacon_block" "helpers" "from" }} AS bb FINAL
GLOBAL LEFT JOIN payload_events pe ON bb.block_root = pe.block_root
GLOBAL LEFT JOIN payloads p ON toString(pe.payload_block_hash) = p.block_hash
WHERE slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) - INTERVAL 384 SECOND AND fromUnixTimestamp({{ .bounds.end }})
    AND (slot_start_date_time >= fromUnixTimestamp({{ .bounds.start }}) OR ifNull(bb.execution_payload_block_hash, '') = '')
    AND meta_network_name = '{{ .env.NETWORK }}'
GROUP BY slot_start_date_time, block_root
SETTINGS join_use_nulls = 1
