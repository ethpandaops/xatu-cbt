---
table: int_lighter_withdrawal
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
  - "{{transformation}}.int_lighter_asset_config"
---
-- One row per WithdrawPending event of the Lighter rollup contract, which it emits when it pays out an
-- account's pending balance to the account's L1 address:
--   WithdrawPending(address indexed owner, uint128 amount), USDC only, until December 2025
--   WithdrawPending(address indexed owner, uint16 assetIndex, uint128 baseAmount)
-- Pending balances come from executed batches, desert exits and cancelled deposits. baseAmount counts
-- ticks of an asset in int_lighter_asset_config, which holds every asset registered before the interval.
-- The first event predates asset registration and carries raw USDC: Lighter's governance contract was
-- deployed with mainnet USDC, which became asset 3 with a tick size of 1, as legacy balances still pay.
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
withdrawals AS (
    SELECT
        block_number, transaction_index, transaction_hash, log_index, address,
        topic0 = '0xef80235b5f4cf1822ad6a8621af41ac64372ff672c402874f507fc63dbe5e06f' AS with_asset,
        lower(concat('0x', substring(assumeNotNull(topic1), 27, 40))) AS owner,
        if(with_asset, reinterpretAsUInt16(reverse(unhex(substring(assumeNotNull(data), 3, 64)))), toUInt16(3)) AS asset_index,
        reinterpretAsUInt128(reverse(unhex(substring(assumeNotNull(data), if(with_asset, 67, 3), 64)))) AS base_amount
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND address GLOBAL IN (SELECT address FROM rollups)
        AND topic0 IN (
            '0x557736d88d2d6dc50f9ffb2e3d7602f7047c5211e49c80d32757191ad7c6dc9e',
            '0xef80235b5f4cf1822ad6a8621af41ac64372ff672c402874f507fc63dbe5e06f'
        )
        AND length(topic1) = 66
        AND length(data) = 2 + 64 * if(with_asset, 2, 1)
),
assets AS (
    SELECT asset_index, token_address, tick_size
    FROM {{ index .dep "{{transformation}}" "int_lighter_asset_config" "helpers" "from" }} FINAL
),
blocks AS (
    SELECT block_number, block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND block_number GLOBAL IN (SELECT block_number FROM withdrawals)
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    'lighter' AS chain,
    toUInt32(w.block_number) AS block_number,
    b.block_date_time AS block_date_time,
    toUInt32(w.transaction_index) AS transaction_index,
    w.transaction_hash AS transaction_hash,
    w.log_index AS log_index,
    w.address AS rollup,
    w.owner AS from_address,
    w.owner AS to_address,
    w.asset_index AS asset_index,
    w.base_amount AS base_amount,
    if(w.with_asset, a.token_address, '0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48') AS token_address,
    toUInt256(w.base_amount) * toUInt256(if(w.with_asset, a.tick_size, 1)) AS amount
FROM withdrawals AS w
GLOBAL INNER JOIN blocks AS b ON w.block_number = b.block_number
GLOBAL LEFT JOIN assets AS a ON a.asset_index = w.asset_index
SETTINGS join_use_nulls = 1
