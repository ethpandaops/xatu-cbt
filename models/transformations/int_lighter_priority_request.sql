---
table: int_lighter_priority_request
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
  - "{{external}}.canonical_execution_logs"
  - "{{external}}.canonical_execution_block"
  - "{{transformation}}.dim_bridge_contract"
---
-- One row per NewPriorityRequest event of the Lighter rollup contract:
--   NewPriorityRequest(address sender, uint64 serialId, uint8 pubdataType, bytes pubData, uint64 expirationTimestamp)
-- Deposits and every request an L1 account makes of the exchange queue one. The operator must execute
-- each request before it expires, or anyone can switch the contract to desert mode. pubdataType codes
-- differ between contract versions, so the type is kept as emitted.
--
-- dim_bridge_contract is scheduled, so it gives this model no bounds. Until its first run has loaded
-- Lighter's contracts, this first statement fails the interval on mainnet, and CBT retries it instead of
-- recording it with no rows. Other networks have no Lighter contracts and run with none.
SELECT throwIf(
    '{{ .env.NETWORK }}' = 'mainnet'
    AND (SELECT count() FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL WHERE chain = 'lighter') = 0,
    'dim_bridge_contract has no Lighter contracts yet'
);

INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
rollups AS (
    SELECT DISTINCT address
    FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
    WHERE chain = 'lighter' AND role = 'rollup'
),
requests AS (
    SELECT
        block_number, transaction_index, transaction_hash, log_index, address,
        assumeNotNull(data) AS data,
        3 + 2 * reinterpretAsUInt64(reverse(unhex(substring(data, 195, 64)))) AS pubdata_position,
        reinterpretAsUInt64(reverse(unhex(substring(data, pubdata_position, 64)))) AS pubdata_size
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND address GLOBAL IN (SELECT address FROM rollups)
        AND topic0 = '0xefdd379e3e15772fcc7d2a67fa5bbb0790b932724153aded4648307094733b2f'
        AND length(data) >= 2 + 64 * 6
),
blocks AS (
    SELECT block_number, block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND block_number GLOBAL IN (SELECT block_number FROM requests)
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    'lighter' AS chain,
    toUInt32(r.block_number) AS block_number,
    b.block_date_time AS block_date_time,
    toUInt32(r.transaction_index) AS transaction_index,
    r.transaction_hash AS transaction_hash,
    r.log_index AS log_index,
    r.address AS rollup,
    lower(concat('0x', substring(r.data, 27, 40))) AS sender,
    reinterpretAsUInt64(reverse(unhex(substring(r.data, 67, 64)))) AS serial_id,
    reinterpretAsUInt8(reverse(unhex(substring(r.data, 131, 64)))) AS pubdata_type,
    lower(concat('0x', substring(r.data, r.pubdata_position + 64, 2 * r.pubdata_size))) AS pubdata,
    toDateTime(reinterpretAsUInt64(reverse(unhex(substring(r.data, 259, 64))))) AS expiration_date_time
FROM requests AS r
GLOBAL INNER JOIN blocks AS b ON r.block_number = b.block_number
WHERE r.pubdata_position + 64 + 2 * r.pubdata_size <= length(r.data) + 1
