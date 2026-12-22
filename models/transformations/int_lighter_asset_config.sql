---
table: int_lighter_asset_config
type: incremental
interval:
  type: block
  max: 50000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 30s"
tags:
  - execution
  - bridge
dependencies:
  - "{{external}}.canonical_execution_logs"
  - "{{transformation}}.dim_bridge_contract"
---
-- One row per asset the Lighter rollup contract registered:
--   RegisterAssetConfig(uint16 assetIndex, address tokenAddress, uint8 withdrawalsEnabled,
--     uint56 extensionMultiplier, uint128 tickSize, uint64 depositCapTicks, uint64 minDepositTicks)
-- The contract registers an asset index once and never changes its token or tick size, and amounts in
-- its events count ticks. Asset 1 is ETH, registered with the zero address.
--
-- Tail fill keeps every asset registered before a block in the table once the block is covered, which
-- the deposit and withdrawal models rely on to price amounts.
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
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    'lighter' AS chain,
    reinterpretAsUInt16(reverse(unhex(substring(data, 3, 64)))) AS asset_index,
    if(token = '0x0000000000000000000000000000000000000000', NULL, token) AS token_address,
    reinterpretAsUInt128(reverse(unhex(substring(data, 259, 64)))) AS tick_size,
    toUInt32(block_number) AS block_number,
    transaction_hash,
    address AS rollup
FROM (
    SELECT block_number, transaction_hash, address, assumeNotNull(data) AS data,
        lower(concat('0x', substring(data, 91, 40))) AS token
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND address GLOBAL IN (
            SELECT address
            FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
            WHERE chain = 'lighter' AND role = 'rollup'
        )
        AND topic0 = '0xf1b24e81016b9f39e2290cf2a9303264a07534a569df7e6200a39573d7f26b0c'
        AND length(data) = 2 + 64 * 7
)
