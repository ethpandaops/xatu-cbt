---
table: int_block_access_list_read_coverage
type: incremental
interval:
  type: block
  max: 1000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 5m"
  backfill: "@every 1m"
tags:
  - execution
  - block_access_list
  - storage
  - glamsterdam
  - eip7928
dependencies:
  - "{{external}}.canonical_execution_bal_storage_reads"
  - "{{external}}.canonical_execution_bal_code_changes"
  - "{{external}}.canonical_execution_storage_reads"
---
-- One row per block comparing the storage reads its EIP-7928 block access list declares with the slots its
-- transactions actually touched, as the prestate tracer behind canonical_execution_storage_reads lists them.
--
-- A BAL's storage reads are not tied to a transaction, so a client can only confirm them after executing the
-- whole block. A builder can therefore declare reads nothing performs and make every client prefetch them, which
-- EIP-7928's security considerations bound with the item cap but cannot reject. Each declared read falls in the
-- first of these that applies:
--   traced: the tracer lists the slot for that address in the block.
--   system_contract: the address is one of the system contracts whose calls before and after the transactions
--     (EIP-2935, EIP-4788, EIP-7002, EIP-7251 and EIP-8282) read storage but are not traced.
--   created_account: the address got code in the block, and the prestate has no storage for an account created
--     in it.
--   untraced_account: the tracer lists no slot of that address in the block.
--   unmatched: the tracer lists the address but not the slot, the candidates for reads nothing performed.
--
-- Slots are compared as 32-byte lower-case hex: a BAL carries them as minimal integers.
--
-- The external models only report their min and max block, and Cannon can still be writing between them. CBT
-- never goes back to a processed range, so this first statement fails the task, and CBT retries it, while the
-- BAL or traced reads have not reached the end of the range.
SELECT throwIf(
    (
        SELECT count() = 0
        FROM (
            SELECT 1
            FROM {{ index .dep "{{external}}" "canonical_execution_bal_storage_reads" "helpers" "from" }}
            WHERE block_number >= {{ .bounds.end }}
                AND meta_network_name = '{{ .env.NETWORK }}'
            LIMIT 1
        )
    )
    OR (
        SELECT count() = 0
        FROM (
            SELECT 1
            FROM {{ index .dep "{{external}}" "canonical_execution_storage_reads" "helpers" "from" }}
            WHERE block_number >= {{ .bounds.end }}
                AND meta_network_name = '{{ .env.NETWORK }}'
            LIMIT 1
        )
    ),
    'canonical_execution_bal_storage_reads or canonical_execution_storage_reads has not reached the end of this range, waiting for Cannon to write it'
);

INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    (s) -> leftPad(lower(replaceRegexpOne(s, '^0x', '')), 64, '0') AS normalise_slot,
    [
        '0x0000f90827f1c53a10cb7a02335b175320002935',
        '0x000f3df6d732807ef1319fb7b8bb8522d0beac02',
        '0x00000961ef480eb55e80d19ad83579a64c007002',
        '0x0000bbddc7ce488642fb579f8b00f3a590007251',
        '0x0000bff46984e3725691fa540a8c7589300d8282',
        '0x000064d678505ad48f8ccb093bc65613800e8282'
    ] AS system_contracts,
    declared AS (
        SELECT DISTINCT
            block_number,
            lower(address) AS address,
            cityHash64(normalise_slot(slot)) AS slot_key
        FROM {{ index .dep "{{external}}" "canonical_execution_bal_storage_reads" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
    ),
    accounts AS (
        SELECT
            block_number,
            address,
            groupUniqArrayIf(slot_key, is_trace) AS traced_slot_keys,
            max(is_trace) AS is_traced_account,
            max(NOT is_trace) AS is_created_account
        FROM (
            SELECT
                block_number,
                lower(contract_address) AS address,
                cityHash64(normalise_slot(slot)) AS slot_key,
                true AS is_trace
            FROM {{ index .dep "{{external}}" "canonical_execution_storage_reads" "helpers" "from" }}
            WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
                AND meta_network_name = '{{ .env.NETWORK }}'
            UNION ALL
            SELECT
                block_number,
                lower(address) AS address,
                toUInt64(0) AS slot_key,
                false AS is_trace
            FROM {{ index .dep "{{external}}" "canonical_execution_bal_code_changes" "helpers" "from" }}
            WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
                AND meta_network_name = '{{ .env.NETWORK }}'
                AND new_code NOT IN ('', '0x')
        )
        GROUP BY block_number, address
    ),
    compared AS (
        SELECT
            d.block_number AS block_number,
            d.address AS address,
            multiIf(
                has(a.traced_slot_keys, d.slot_key), 'traced',
                has(system_contracts, d.address), 'system_contract',
                a.is_created_account, 'created_account',
                NOT a.is_traced_account, 'untraced_account',
                'unmatched'
            ) AS coverage
        FROM declared AS d
        LEFT JOIN accounts AS a ON a.block_number = d.block_number AND a.address = d.address
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    block_number,
    toUInt32(count()) AS bal_storage_read_count,
    toUInt32(countIf(coverage = 'traced')) AS traced_read_count,
    toUInt32(countIf(coverage = 'system_contract')) AS system_contract_read_count,
    toUInt32(countIf(coverage = 'created_account')) AS created_account_read_count,
    toUInt32(countIf(coverage = 'untraced_account')) AS untraced_account_read_count,
    toUInt32(countIf(coverage = 'unmatched')) AS unmatched_read_count,
    arraySlice(arraySort(groupUniqArrayIf(address, coverage = 'unmatched')), 1, 20) AS unmatched_read_addresses
FROM compared
GROUP BY block_number
SETTINGS parallel_distributed_insert_select = 0, join_use_nulls = 0
