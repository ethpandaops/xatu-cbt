---
table: int_block_access_list_spurious_read
type: incremental
interval:
  type: block
  max: 1000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 1m"
tags:
  - execution
  - block_access_list
  - storage
  - glamsterdam
  - eip7928
dependencies:
  - "{{external}}.canonical_execution_bal_storage_reads"
  - "{{external}}.canonical_execution_storage_reads"
---
-- One row per block comparing the storage reads its EIP-7928 block access list declares with the slots its
-- transactions actually touched.
--
-- A BAL's storage reads are not tied to a transaction, so a client can only confirm them after executing the
-- whole block. A builder can therefore declare reads nothing performs and make every client prefetch them, which
-- EIP-7928's security considerations bound with the item cap but cannot reject. spurious_read_count counts
-- declared reads no transaction touched: canonical_execution_storage_reads comes from the prestate tracer, which
-- lists every slot a transaction read or wrote.
--
-- The system calls before and after the transactions (EIP-2935, EIP-4788, EIP-7002 and EIP-7251) read storage
-- but are not traced, so reads of those four contracts are counted apart in system_contract_read_count.
--
-- Slots are compared as 32-byte lower-case hex: a BAL carries them as minimal integers.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    (s) -> leftPad(lower(replaceRegexpOne(s, '^0x', '')), 64, '0') AS normalise_slot,
    [
        '0x0000f90827f1c53a10cb7a02335b175320002935',
        '0x000f3df6d732807ef1319fb7b8bb8522d0beac02',
        '0x00000961ef480eb55e80d19ad83579a64c007002',
        '0x0000bbddc7ce488642fb579f8b00f3a590007251'
    ] AS system_contracts,
    declared AS (
        SELECT DISTINCT
            block_number,
            lower(address) AS address,
            normalise_slot(slot) AS slot
        FROM {{ index .dep "{{external}}" "canonical_execution_bal_storage_reads" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
    ),
    traced AS (
        SELECT DISTINCT
            block_number,
            lower(contract_address) AS address,
            normalise_slot(slot) AS slot
        FROM {{ index .dep "{{external}}" "canonical_execution_storage_reads" "helpers" "from" }}
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND (block_number, lower(contract_address)) GLOBAL IN (SELECT block_number, address FROM declared)
    ),
    compared AS (
        SELECT
            d.block_number AS block_number,
            d.address AS address,
            has(system_contracts, d.address) AS is_system_contract,
            t.slot != '' AS is_traced
        FROM declared AS d
        GLOBAL LEFT JOIN traced AS t
            ON t.block_number = d.block_number AND t.address = d.address AND t.slot = d.slot
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    block_number,
    toUInt32(count()) AS bal_storage_read_count,
    toUInt32(countIf(is_traced)) AS traced_read_count,
    toUInt32(countIf(is_system_contract AND NOT is_traced)) AS system_contract_read_count,
    toUInt32(countIf(NOT is_system_contract AND NOT is_traced)) AS spurious_read_count,
    arraySort(groupUniqArrayIf(20)(address, NOT is_system_contract AND NOT is_traced)) AS spurious_read_addresses
FROM compared
GROUP BY block_number
SETTINGS parallel_distributed_insert_select = 0
