CREATE TABLE int_address_first_signed_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `address` String COMMENT 'Address, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block the address''s nonce rose from zero in, where no contract was created at it. For an account without code its key signed a transaction or an EIP-7702 authorization there' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (address, block_number)
SETTINGS
    deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'When each address''s nonce first rose from zero other than at its own contract creation, which for an account without code is the first time its key signed. Its earliest row is the first time';

CREATE TABLE int_address_first_signed ON CLUSTER '{cluster}' AS int_address_first_signed_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_address_first_signed_local,
    cityHash64(address)
);

ALTER TABLE int_address_first_signed_local ON CLUSTER '{cluster}'
ADD PROJECTION p_by_block
(
    SELECT *
    ORDER BY (block_number, address)
);

CREATE TABLE int_address_eth_reward_by_block_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt32 COMMENT 'Proof-of-work block that paid the reward' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of that block' CODEC(DoubleDelta, ZSTD(1)),
    `address` String COMMENT 'Address credited, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `reward_count` UInt32 COMMENT 'Number of block and uncle rewards to the address in the block' CODEC(ZSTD(1)),
    `amount` UInt256 COMMENT 'ETH credited in wei' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (address, block_number)
COMMENT 'ETH credited to each address by proof-of-work block and uncle rewards, per block. Rewards change balances without a transaction';

CREATE TABLE int_address_eth_reward_by_block ON CLUSTER '{cluster}' AS int_address_eth_reward_by_block_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_address_eth_reward_by_block_local,
    cityHash64(address)
);

CREATE TABLE dim_address_irregular_balance_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `address` String COMMENT 'Address, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block that set the balance' CODEC(ZSTD(1)),
    `balance` UInt256 COMMENT 'Balance in wei the block left the address with' CODEC(ZSTD(1)),
    `cause` LowCardinality(String) COMMENT 'genesis: the genesis allocation. dao_fork: mainnet''s DAO fork emptied the account' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
)
ORDER BY (address, block_number)
COMMENT 'Balances the chain set without a transaction, so no balance diff records them';

CREATE TABLE dim_address_irregular_balance ON CLUSTER '{cluster}' AS dim_address_irregular_balance_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    dim_address_irregular_balance_local,
    cityHash64(address)
);

CREATE TABLE int_address_eth_balance_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'UTC day of the block time' CODEC(DoubleDelta, ZSTD(1)),
    `address` String COMMENT 'Address, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `first_block_number` UInt32 COMMENT 'Block of the first transaction that day that changed the balance' CODEC(ZSTD(1)),
    `first_block_date_time` DateTime COMMENT 'Timestamp of that block' CODEC(ZSTD(1)),
    `balance_before` UInt256 COMMENT 'Balance in wei just before that transaction' CODEC(ZSTD(1)),
    `last_block_number` UInt32 COMMENT 'Block of the last transaction that day that changed the balance' CODEC(ZSTD(1)),
    `last_block_date_time` DateTime COMMENT 'Timestamp of that block' CODEC(ZSTD(1)),
    `balance_after` UInt256 COMMENT 'Balance in wei just after that transaction, before withdrawals applied at the end of its block or later' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toYYYYMM(day_start_date)
ORDER BY (day_start_date, address)
SETTINGS
    deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Each address''s ETH balance before its first and after its last balance-changing transaction of each UTC day. Withdrawals change balances without a transaction and are not included';

CREATE TABLE int_address_eth_balance_daily ON CLUSTER '{cluster}' AS int_address_eth_balance_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_address_eth_balance_daily_local,
    cityHash64(address)
);

ALTER TABLE int_address_eth_balance_daily_local ON CLUSTER '{cluster}'
ADD PROJECTION p_by_address
(
    SELECT *
    ORDER BY (address, day_start_date)
);

CREATE TABLE int_address_eth_balance_seed_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'First day fct_address_eth_balance_daily wrote, which it computed these addresses'' balances for from scratch' CODEC(DoubleDelta, ZSTD(1)),
    `address` String COMMENT 'Address, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `withdrawal_address` Bool COMMENT 'Whether the address had received a beacon chain withdrawal by the end of the day' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) ORDER BY (day_start_date, address)
COMMENT 'Addresses that could have held at least 10 ETH or received a withdrawal by the end of the first day fct_address_eth_balance_daily wrote, gathered once so that day reads them once';

CREATE TABLE int_address_eth_balance_seed ON CLUSTER '{cluster}' AS int_address_eth_balance_seed_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_address_eth_balance_seed_local,
    cityHash64(address)
);

CREATE TABLE fct_address_eth_balance_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'UTC day the balance is at the end of' CODEC(DoubleDelta, ZSTD(1)),
    `address` String COMMENT 'Address, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `balance` UInt256 COMMENT 'Balance in wei at the end of the day, including withdrawals' CODEC(ZSTD(1)),
    `key_exposure` LowCardinality(String) COMMENT 'contract: a contract was created at the address. signed: its key has signed a transaction or EIP-7702 authorization, so its public key is on chain. never_signed: neither, so only the hash of its public key is known' CODEC(ZSTD(1)),
    `signed_block_number` Nullable(UInt32) COMMENT 'Block the address first signed in, null if it has not' CODEC(ZSTD(1)),
    `created_block_number` Nullable(UInt32) COMMENT 'Block a contract was first created at the address in, null if none was' CODEC(ZSTD(1)),
    `withdrawal_address` Bool COMMENT 'Whether the address has received a beacon chain withdrawal' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toYYYYMM(day_start_date)
ORDER BY (day_start_date, address)
COMMENT 'End-of-day ETH balance and key exposure of every address holding at least 10 ETH, and of every address that has received a beacon chain withdrawal';

CREATE TABLE fct_address_eth_balance_daily ON CLUSTER '{cluster}' AS fct_address_eth_balance_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_address_eth_balance_daily_local,
    cityHash64(address)
);

CREATE TABLE fct_address_eth_balance_by_key_exposure_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'UTC day the balances are at the end of' CODEC(DoubleDelta, ZSTD(1)),
    `key_exposure` LowCardinality(String) COMMENT 'contract, signed or never_signed, as in fct_address_eth_balance_daily' CODEC(ZSTD(1)),
    `eth_tier` UInt32 COMMENT 'Lower bound of the balance band in ETH: 10, 100, 1000, 10000 or 100000. Each band runs up to the next' CODEC(ZSTD(1)),
    `usd_tier` UInt64 COMMENT 'Lower bound of the balance band in US dollars at the day''s closing ETH/USD price: 1000000, 10000000, 100000000 or 1000000000, each running up to the next, or 0 below 1000000 or without a price' CODEC(ZSTD(1)),
    `address_count` UInt32 COMMENT 'Addresses in the band' CODEC(ZSTD(1)),
    `balance` UInt256 COMMENT 'Their combined balance in wei' CODEC(ZSTD(1)),
    `eth_usd_price` Nullable(Float64) COMMENT 'Closing Chainlink ETH/USD price of the day used for usd_tier, null without one' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toYYYYMM(day_start_date)
ORDER BY (day_start_date, key_exposure, eth_tier, usd_tier)
COMMENT 'Addresses holding at least 10 ETH and their combined balance per UTC day, key exposure and balance band';

CREATE TABLE fct_address_eth_balance_by_key_exposure_daily ON CLUSTER '{cluster}' AS fct_address_eth_balance_by_key_exposure_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_address_eth_balance_by_key_exposure_daily_local,
    cityHash64(day_start_date)
);

CREATE TABLE fct_address_key_exposure_transition_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'UTC day the transition happened over, from the end of the day before to the end of this one' CODEC(DoubleDelta, ZSTD(1)),
    `from_key_exposure` LowCardinality(String) COMMENT 'Key exposure at the end of the day before: contract, signed, never_signed, or below_10_eth when the address held less than 10 ETH' CODEC(ZSTD(1)),
    `to_key_exposure` LowCardinality(String) COMMENT 'Key exposure at the end of the day, with the same values' CODEC(ZSTD(1)),
    `eth_tier` UInt32 COMMENT 'Balance band in ETH of the larger of the two balances, as eth_tier in fct_address_eth_balance_by_key_exposure_daily' CODEC(ZSTD(1)),
    `address_count` UInt32 COMMENT 'Addresses that made the transition' CODEC(ZSTD(1)),
    `balance_before` UInt256 COMMENT 'Their combined balance in wei at the end of the day before, counting only balances of at least 10 ETH' CODEC(ZSTD(1)),
    `balance_after` UInt256 COMMENT 'Their combined balance in wei at the end of the day, counting only balances of at least 10 ETH' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toYYYYMM(day_start_date)
ORDER BY (day_start_date, from_key_exposure, to_key_exposure, eth_tier)
COMMENT 'Addresses that held at least 10 ETH at the end of a UTC day or the day before, by how their key exposure changed over the day';

CREATE TABLE fct_address_key_exposure_transition_daily ON CLUSTER '{cluster}' AS fct_address_key_exposure_transition_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_address_key_exposure_transition_daily_local,
    cityHash64(day_start_date)
);
