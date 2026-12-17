---
table: int_op_deposit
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
  - "{{transformation}}.int_op_portal_event"
---
-- One row per TransactionDeposited event: every L1 to L2 transaction through an
-- OP Stack portal, including those the standard bridge and messenger send.
--
-- Version 0 packs the deposit into opaqueData as
-- abi.encodePacked(uint256 mint, uint256 value, uint64 gasLimit, bool isCreation, bytes data),
-- after the ABI offset and length words of the event data. Other versions keep
-- their header columns and leave these null.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    updated_date_time, chain, block_number, block_date_time, transaction_index, transaction_hash, log_index,
    portal, from_address, to_address, version,
    if(packed, reinterpretAsUInt256(reverse(unhex(substring(data, 131, 64)))), NULL) AS mint,
    if(packed, reinterpretAsUInt256(reverse(unhex(substring(data, 195, 64)))), NULL) AS value,
    if(packed, reinterpretAsUInt64(reverse(unhex(substring(data, 259, 16)))), NULL) AS gas_limit,
    if(packed, substring(data, 275, 2) = '01', NULL) AS is_creation,
    if(packed, toUInt32(opaque_size - 73), NULL) AS data_size
FROM (
    SELECT
        fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
        chain,
        block_number,
        block_date_time,
        transaction_index,
        transaction_hash,
        log_index,
        portal,
        assumeNotNull(from_address) AS from_address,
        assumeNotNull(to_address) AS to_address,
        reinterpretAsUInt64(reverse(unhex(substring(assumeNotNull(topic3), 51, 16)))) AS version,
        assumeNotNull(data) AS data,
        reinterpretAsUInt64(reverse(unhex(substring(data, 115, 16)))) AS opaque_size,
        version = 0 AND opaque_size >= 73 AND length(data) >= 2 + 128 + 2 * opaque_size AS packed
    FROM {{ index .dep "{{transformation}}" "int_op_portal_event" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND event_name = 'transaction_deposited'
)
