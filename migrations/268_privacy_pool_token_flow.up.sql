CREATE TABLE int_privacy_pool_token_flow_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the transaction' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of the transaction in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that moved the token, or whose events record it' CODEC(ZSTD(1)),
    `protocol` LowCardinality(String) COMMENT 'railgun, tornado_cash or privacy_pools (0xbow)',
    `pool_address` String COMMENT 'Contract that holds the token, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `token_address` String COMMENT 'ERC-20 token, lowercase 0x-prefixed. Any token can emit a Transfer that names a pool, so one the pool never recorded says nothing about it' CODEC(ZSTD(1)),
    `inflow` UInt256 COMMENT 'Amount the token''s Transfer events moved into the pool, in its smallest unit' CODEC(ZSTD(1)),
    `outflow` UInt256 COMMENT 'Amount the token''s Transfer events moved out of the pool, relayer and protocol fees included, in its smallest unit' CODEC(ZSTD(1)),
    `recorded_inflow` Nullable(UInt256) COMMENT 'Amount the pool''s own events say was deposited, in the token''s smallest unit. NULL for Railgun before block 16,076,984, whose events have another format' CODEC(ZSTD(1)),
    `recorded_outflow` Nullable(UInt256) COMMENT 'Amount the pool''s own events say was withdrawn, fees included, in the token''s smallest unit. NULL for Railgun before block 16,076,984' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (block_number, transaction_hash, pool_address, token_address)
COMMENT 'ERC-20 tokens moved into and out of Railgun, Tornado Cash''s token pools and Privacy Pools per transaction, next to the amounts the contract''s own events record';

CREATE TABLE int_privacy_pool_token_flow ON CLUSTER '{cluster}' AS int_privacy_pool_token_flow_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_privacy_pool_token_flow_local,
    cityHash64(block_number)
);

CREATE TABLE fct_privacy_pool_token_balance_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC). A day without a transaction for the pool and token has no row' CODEC(DoubleDelta, ZSTD(1)),
    `protocol` LowCardinality(String) COMMENT 'railgun, tornado_cash or privacy_pools (0xbow)',
    `pool_address` String COMMENT 'Contract that holds the token, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `token_address` String COMMENT 'ERC-20 token the pool has recorded at least once, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `balance` Int256 COMMENT 'Balance at the end of the day in the token''s smallest unit: the sum of its Transfer events, so it drifts from balanceOf for tokens that move balances without one, such as rebasing tokens' CODEC(ZSTD(1)),
    `inflow` UInt256 COMMENT 'Amount that came in during the day' CODEC(ZSTD(1)),
    `outflow` UInt256 COMMENT 'Amount that went out during the day' CODEC(ZSTD(1)),
    `unexplained_outflow` UInt256 COMMENT 'Amount that left beyond what the pool''s own events record, summed over transactions, each compared net of what came in. Always 0 for Railgun before block 16,076,984, which can''t be compared' CODEC(ZSTD(1)),
    `unexplained_transaction_count` UInt32 COMMENT 'Transactions with an unexplained outflow' CODEC(ZSTD(1)),
    `transaction_count` UInt32 COMMENT 'Transactions that moved or recorded the token' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, pool_address, token_address)
COMMENT 'Token balance of Railgun, Tornado Cash''s token pools and Privacy Pools per day, with what left without a matching event';

CREATE TABLE fct_privacy_pool_token_balance_daily ON CLUSTER '{cluster}' AS fct_privacy_pool_token_balance_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_privacy_pool_token_balance_daily_local,
    cityHash64(day_start_date, pool_address, token_address)
);
