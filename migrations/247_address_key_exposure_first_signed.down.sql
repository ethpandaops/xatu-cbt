-- A column in the sorting key can't be dropped, so both tables are recreated as they were and rebuild from their
-- first day.
DROP TABLE IF EXISTS fct_address_key_exposure_transition_daily ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_address_key_exposure_transition_daily_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_address_key_exposure_settled_transition_daily ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_address_key_exposure_settled_transition_daily_local ON CLUSTER '{cluster}' SYNC;

CREATE TABLE fct_address_key_exposure_transition_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'UTC day the transition happened over, from the end of the day before to the end of this one' CODEC(DoubleDelta, ZSTD(1)),
    `from_key_exposure` LowCardinality(String) COMMENT 'Key exposure at the end of the day before: contract, signed, never_signed, or below_1_eth when the address held less than 1 ETH' CODEC(ZSTD(1)),
    `to_key_exposure` LowCardinality(String) COMMENT 'Key exposure at the end of the day, with the same values' CODEC(ZSTD(1)),
    `eth_tier` UInt32 COMMENT 'Balance band in ETH of the larger of the two balances, as eth_tier in fct_address_eth_balance_by_key_exposure_daily' CODEC(ZSTD(1)),
    `address_count` UInt32 COMMENT 'Addresses that made the transition' CODEC(ZSTD(1)),
    `balance_before` UInt256 COMMENT 'Their combined balance in wei at the end of the day before, counting only balances of at least 1 ETH' CODEC(ZSTD(1)),
    `balance_after` UInt256 COMMENT 'Their combined balance in wei at the end of the day, counting only balances of at least 1 ETH' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toYYYYMM(day_start_date)
ORDER BY (day_start_date, from_key_exposure, to_key_exposure, eth_tier)
COMMENT 'Addresses that held at least 1 ETH at the end of a UTC day or the day before, by how their key exposure changed over the day';

CREATE TABLE fct_address_key_exposure_transition_daily ON CLUSTER '{cluster}' AS fct_address_key_exposure_transition_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_address_key_exposure_transition_daily_local,
    cityHash64(day_start_date)
);

CREATE TABLE fct_address_key_exposure_settled_transition_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'UTC day the transition happened over, from the end of the day before to the end of this one' CODEC(DoubleDelta, ZSTD(1)),
    `from_key_exposure` LowCardinality(String) COMMENT 'Key exposure at the end of the day before: contract, signed, never_signed, or below_1_eth when the address held less than 1 ETH' CODEC(ZSTD(1)),
    `to_key_exposure` LowCardinality(String) COMMENT 'Key exposure at the end of the day, with the same values' CODEC(ZSTD(1)),
    `eth_tier` UInt32 COMMENT 'Balance band in ETH of the larger of the two balances, as eth_tier in fct_address_eth_balance_by_key_exposure_daily' CODEC(ZSTD(1)),
    `address_count` UInt32 COMMENT 'Addresses that made the transition' CODEC(ZSTD(1)),
    `balance_before` UInt256 COMMENT 'Their combined balance in wei at the end of the day before, counting only balances of at least 1 ETH' CODEC(ZSTD(1)),
    `balance_after` UInt256 COMMENT 'Their combined balance in wei at the end of the day, counting only balances of at least 1 ETH' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toYYYYMM(day_start_date)
ORDER BY (day_start_date, from_key_exposure, to_key_exposure, eth_tier)
COMMENT 'Addresses that became or stopped being never-signed holders of at least 1 ETH over a UTC day, counting only those that held that state for 7 straight days: the day and the 6 after it when they became one, the 7 days before when they stopped';

CREATE TABLE fct_address_key_exposure_settled_transition_daily ON CLUSTER '{cluster}' AS fct_address_key_exposure_settled_transition_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_address_key_exposure_settled_transition_daily_local,
    cityHash64(day_start_date)
);

ALTER TABLE admin_cbt_incremental_local ON CLUSTER '{cluster}'
DELETE WHERE `table` IN (
    'fct_address_key_exposure_transition_daily',
    'fct_address_key_exposure_settled_transition_daily'
) SETTINGS mutations_sync = 2;
