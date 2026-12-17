---
table: int_lighter_deposit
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
-- One row per Deposit event of the Lighter rollup contract:
--   Deposit(uint48 toAccountIndex, address toAddress, uint128 amount), USDC only, until December 2025
--   Deposit(uint48 toAccountIndex, address toAddress, uint16 assetIndex, uint8 routeType, uint128 baseAmount)
-- baseAmount counts ticks of an asset in int_lighter_asset_config, which holds every asset registered
-- before the interval, and the contract only accepts deposits of registered assets. The first event
-- predates asset registration and carries raw USDC: Lighter's governance contract was deployed with
-- mainnet USDC, which became asset 3 with a tick size of 1.
--
-- Every deposit queues a priority request first, so the NewPriorityRequest event just before it names
-- the account that sent the funds.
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
logs AS (
    SELECT block_number, transaction_index, transaction_hash, log_index, address, topic0, assumeNotNull(data) AS data
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND address GLOBAL IN (SELECT address FROM rollups)
        AND topic0 IN (
            '0x15dce32b28da4e9abe948d3acb53e6764159ef75b454aa1030604232a8d366bb',
            '0x493c3b8240368e8343bcd42cac5f4b8b161c06d061710e542a72f06a40ddd9d1',
            '0xefdd379e3e15772fcc7d2a67fa5bbb0790b932724153aded4648307094733b2f'
        )
),
deposits AS (
    SELECT
        block_number, transaction_index, transaction_hash, log_index, address,
        topic0 = '0x493c3b8240368e8343bcd42cac5f4b8b161c06d061710e542a72f06a40ddd9d1' AS with_asset,
        reinterpretAsUInt64(reverse(unhex(substring(data, 3, 64)))) AS account_index,
        lower(concat('0x', substring(data, 91, 40))) AS to_address,
        if(with_asset, reinterpretAsUInt16(reverse(unhex(substring(data, 131, 64)))), toUInt16(3)) AS asset_index,
        if(with_asset, reinterpretAsUInt8(reverse(unhex(substring(data, 195, 64)))), NULL) AS route_type,
        reinterpretAsUInt128(reverse(unhex(substring(data, if(with_asset, 259, 131), 64)))) AS base_amount
    FROM logs
    WHERE topic0 != '0xefdd379e3e15772fcc7d2a67fa5bbb0790b932724153aded4648307094733b2f'
        AND length(data) = 2 + 64 * if(with_asset, 5, 3)
),
senders AS (
    SELECT block_number, transaction_hash, log_index + 1 AS deposit_log_index, lower(concat('0x', substring(data, 27, 40))) AS sender
    FROM logs
    WHERE topic0 = '0xefdd379e3e15772fcc7d2a67fa5bbb0790b932724153aded4648307094733b2f'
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
        AND block_number GLOBAL IN (SELECT block_number FROM deposits)
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    'lighter' AS chain,
    toUInt32(d.block_number) AS block_number,
    b.block_date_time AS block_date_time,
    toUInt32(d.transaction_index) AS transaction_index,
    d.transaction_hash AS transaction_hash,
    d.log_index AS log_index,
    d.address AS rollup,
    s.sender AS from_address,
    d.to_address AS to_address,
    d.account_index AS account_index,
    d.asset_index AS asset_index,
    d.route_type AS route_type,
    d.base_amount AS base_amount,
    if(d.with_asset, a.token_address, '0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48') AS token_address,
    toUInt256(d.base_amount) * toUInt256(if(d.with_asset, a.tick_size, 1)) AS amount
FROM deposits AS d
GLOBAL INNER JOIN blocks AS b ON d.block_number = b.block_number
GLOBAL LEFT JOIN senders AS s
    ON s.block_number = d.block_number
    AND s.transaction_hash = d.transaction_hash
    AND s.deposit_log_index = d.log_index
GLOBAL LEFT JOIN assets AS a ON a.asset_index = d.asset_index
SETTINGS join_use_nulls = 1
