---
table: int_bridge_contract_implementation
type: incremental
interval:
  type: block
  max: 50000
fill:
  direction: "head"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 30s"
tags:
  - execution
  - bridge
dependencies:
  - "{{external}}.canonical_execution_storage_diffs"
  - "{{external}}.canonical_execution_block"
  - "{{transformation}}.dim_bridge_contract"
---
-- Writes to the EIP-1967 implementation, admin and secondary implementation slots of every contract in
-- dim_bridge_contract, one row per contract, slot and transaction that changed the value. OP Stack chains keep
-- their L1StandardBridge behind a ChugSplash proxy, which uses the same slots but emits no event when upgraded.
-- https://eips.ethereum.org/EIPS/eip-1967
-- dim_bridge_contract is a scheduled model, so CBT does not wait for it. A range processed before it has run would
-- miss every contract for good, so this first statement fails the task, and CBT retries it, until it has. The registry
-- lists mainnet contracts only, so other networks run with no rows.
SELECT throwIf(
    (SELECT count() FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL) = 0
        AND '{{ .env.NETWORK }}' = 'mainnet',
    'dim_bridge_contract is empty, waiting for it to run'
);

INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    contracts AS (
        SELECT
            address,
            argMax(chain, start_block) AS chain,
            argMax(role, start_block) AS role
        FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
        GROUP BY address
    ),
    slots AS (
        SELECT *
        FROM values(
            'slot String, slot_name String',
            ('0x360894a13ba1a3210667c828492db98dca3e2076cc3735a920a3ca505d382bbc', 'implementation'),
            ('0xb53127684a568b3173ae13b9f8a6016e243e63b6e8ee1178d6a717850b5d6103', 'admin'),
            ('0x2b1dbce74324248c222f0ec2d5ed7bd323cfc425b336f0253c5ccfda7265546d', 'secondary_implementation')
        )
    ),
    writes AS (
        SELECT
            block_number,
            transaction_index,
            transaction_hash,
            address,
            slot,
            argMin(from_value, internal_index) AS from_value,
            argMax(to_value, internal_index) AS to_value
        FROM {{ index .dep "{{external}}" "canonical_execution_storage_diffs" "helpers" "from" }}
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND address GLOBAL IN (SELECT address FROM contracts)
            AND slot GLOBAL IN (SELECT slot FROM slots)
        GROUP BY block_number, transaction_index, transaction_hash, address, slot
        HAVING from_value != to_value
    ),
    blocks AS (
        SELECT block_number, any(block_date_time) AS block_date_time
        FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }}
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
        GROUP BY block_number
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toUInt32(w.block_number) AS block_number,
    b.block_date_time AS block_date_time,
    toUInt32(w.transaction_index) AS transaction_index,
    w.transaction_hash AS transaction_hash,
    c.chain AS chain,
    c.role AS role,
    w.address AS address,
    s.slot_name AS slot_name,
    concat('0x', substring(w.from_value, 27, 40)) AS previous_address,
    concat('0x', substring(w.to_value, 27, 40)) AS new_address
FROM writes AS w
GLOBAL INNER JOIN slots AS s ON s.slot = w.slot
GLOBAL INNER JOIN contracts AS c ON c.address = w.address
GLOBAL INNER JOIN blocks AS b ON b.block_number = w.block_number
SETTINGS parallel_distributed_insert_select = 0
