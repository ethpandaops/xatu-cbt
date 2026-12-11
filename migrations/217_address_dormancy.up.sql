CREATE TABLE int_address_last_signed_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `address` String COMMENT 'Address, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `block_number` UInt32 COMMENT 'Latest block the address''s nonce rose in, other than the block a contract was created at it. For an account without code its key signed a transaction or an EIP-7702 authorization there' CODEC(ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of that block' CODEC(ZSTD(1)),
    INDEX idx_block_number block_number TYPE minmax GRANULARITY 1
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `block_number`
) ORDER BY address
COMMENT 'The latest block each address''s nonce rose in other than at its own contract creation, which for an account without code is the last time its key signed';

CREATE TABLE int_address_last_signed ON CLUSTER '{cluster}' AS int_address_last_signed_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_address_last_signed_local,
    cityHash64(address)
);

CREATE TABLE int_address_signing_after_dormancy_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block the address''s nonce rose in, as in int_address_last_signed' CODEC(DoubleDelta, ZSTD(1)),
    `address` String COMMENT 'Address, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of that block' CODEC(DoubleDelta, ZSTD(1)),
    `previous_block_number` UInt32 COMMENT 'The block its nonce rose in before that' CODEC(ZSTD(1)),
    `previous_block_date_time` DateTime COMMENT 'Timestamp of the previous block, more than a year before block_date_time' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (block_number, address)
COMMENT 'Each time an address''s nonce rose more than a year after it last did, as in int_address_last_signed: for an account without code, its key signed again after more than a year';

CREATE TABLE int_address_signing_after_dormancy ON CLUSTER '{cluster}' AS int_address_signing_after_dormancy_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_address_signing_after_dormancy_local,
    cityHash64(address)
);

CREATE TABLE fct_address_signing_after_dormancy_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'UTC day the address signed on' CODEC(DoubleDelta, ZSTD(1)),
    `address` String COMMENT 'Address, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block its key signed in that day, the first after more than a year without signing' CODEC(ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of that block' CODEC(ZSTD(1)),
    `previous_block_date_time` DateTime COMMENT 'Timestamp of the block its key last signed in before that' CODEC(ZSTD(1)),
    `dormancy` UInt8 COMMENT 'Lower bound of how long it had not signed, in years: 1, 3, 5 or 8. Each band runs up to the next' CODEC(ZSTD(1)),
    `balance` UInt256 COMMENT 'Balance in wei at the end of the day before' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toYYYYMM(day_start_date)
ORDER BY (day_start_date, address)
COMMENT 'Addresses holding at least 1 ETH whose key had signed before, signing again after more than a year without signing, per UTC day';

CREATE TABLE fct_address_signing_after_dormancy_daily ON CLUSTER '{cluster}' AS fct_address_signing_after_dormancy_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_address_signing_after_dormancy_daily_local,
    cityHash64(address)
);

CREATE TABLE fct_address_eth_balance_by_dormancy_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'UTC day the balances are at the end of' CODEC(DoubleDelta, ZSTD(1)),
    `dormancy` UInt8 COMMENT 'Lower bound of how long the addresses had not signed, in years: 0, 1, 3, 5 or 8. Each band runs up to the next. For address_count and balance it is counted to the end of the day, for woken_address_count and woken_balance to when they signed' CODEC(ZSTD(1)),
    `eth_tier` UInt32 COMMENT 'Lower bound of the balance band in ETH: 1, 10, 100, 1000, 10000 or 100000. Each band runs up to the next' CODEC(ZSTD(1)),
    `usd_tier` UInt64 COMMENT 'Lower bound of the balance band in US dollars at the day''s closing ETH/USD price: 1000000, 10000000, 100000000 or 1000000000, each running up to the next, or 0 below 1000000 or without a price' CODEC(ZSTD(1)),
    `address_count` UInt32 COMMENT 'Signed addresses holding at least 1 ETH at the end of the day in the bands' CODEC(ZSTD(1)),
    `balance` UInt256 COMMENT 'Their combined balance in wei' CODEC(ZSTD(1)),
    `woken_address_count` UInt32 COMMENT 'Signed addresses holding at least 1 ETH at the end of the day before that signed on the day after more than a year without signing, as in fct_address_signing_after_dormancy_daily, with their bands from that balance' CODEC(ZSTD(1)),
    `woken_balance` UInt256 COMMENT 'Their combined balance in wei at the end of the day before' CODEC(ZSTD(1)),
    `eth_usd_price` Nullable(Float64) COMMENT 'Closing Chainlink ETH/USD price of the day used for usd_tier, null without one' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toYYYYMM(day_start_date)
ORDER BY (day_start_date, dormancy, eth_tier, usd_tier)
COMMENT 'Signed addresses holding at least 1 ETH and their combined balance per UTC day, by how long since they last signed and balance band, and those that signed again after more than a year';

CREATE TABLE fct_address_eth_balance_by_dormancy_daily ON CLUSTER '{cluster}' AS fct_address_eth_balance_by_dormancy_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_address_eth_balance_by_dormancy_daily_local,
    cityHash64(day_start_date)
);
