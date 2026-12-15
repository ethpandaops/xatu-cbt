-- ============================================================================
-- fct_validator_top_n_by_entity_daily
-- ============================================================================
CREATE TABLE fct_validator_top_n_by_entity_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `epoch` UInt32 COMMENT 'Epoch of the snapshot: the last epoch of the day, or the latest epoch for today' CODEC(DoubleDelta, ZSTD(1)),
    `epoch_start_date_time` DateTime COMMENT 'Wall clock time when the snapshot epoch started' CODEC(DoubleDelta, ZSTD(1)),
    `top_n` UInt16 COMMENT 'Number of validators ranked: the top N active, unslashed validators by effective balance' CODEC(ZSTD(1)),
    `entity` LowCardinality(String) COMMENT 'Entity label from dim_node when the day was written, else the entity holding at least 90% of the labelled validators at the same withdrawal address, else unknown' CODEC(ZSTD(1)),
    `validator_count` UInt32 COMMENT 'The entity''s validators in the top N' CODEC(ZSTD(1)),
    `effective_balance` UInt64 COMMENT 'Effective balance of the entity''s validators in the top N in Gwei' CODEC(ZSTD(1)),
    `entity_validator_count` UInt32 COMMENT 'All of the entity''s active, unslashed validators' CODEC(ZSTD(1)),
    `entity_effective_balance` UInt64 COMMENT 'Effective balance of all of the entity''s active, unslashed validators in Gwei' CODEC(ZSTD(1)),
    `top_n_effective_balance` UInt64 COMMENT 'Effective balance of the whole top N in Gwei' CODEC(ZSTD(1)),
    `network_effective_balance` UInt64 COMMENT 'Effective balance of every active, unslashed validator in Gwei' CODEC(ZSTD(1)),
    `min_effective_balance` UInt64 COMMENT 'Smallest effective balance in the top N in Gwei' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `epoch`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, top_n, entity)
COMMENT 'Validators and stake by entity among the top N active, unslashed validators by effective balance, one snapshot per day. Read the rows of each day''s latest epoch: runs that write one day at the same time can leave rows of an earlier snapshot. An entity with no validator in the top N has no row, or a row of zeros when an earlier run of the day wrote one';

CREATE TABLE fct_validator_top_n_by_entity_daily ON CLUSTER '{cluster}'
AS fct_validator_top_n_by_entity_daily_local
ENGINE = Distributed('{cluster}', currentDatabase(), fct_validator_top_n_by_entity_daily_local, cityHash64(day_start_date));

-- ============================================================================
-- fct_validator_stake_by_withdrawal_address_daily
-- ============================================================================
CREATE TABLE fct_validator_stake_by_withdrawal_address_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC) of the snapshot' CODEC(DoubleDelta, ZSTD(1)),
    `epoch` UInt32 COMMENT 'Epoch of the latest validator snapshot of the day' CODEC(DoubleDelta, ZSTD(1)),
    `epoch_start_date_time` DateTime COMMENT 'Wall clock time when the snapshot epoch started' CODEC(DoubleDelta, ZSTD(1)),
    `withdrawal_address` String COMMENT 'Withdrawal address of 0x01 and 0x02 credentials' CODEC(ZSTD(1)),
    `entity` LowCardinality(String) COMMENT 'Entity label from dim_node when the day was written, else the entity holding at least 90% of the labelled validators at the same withdrawal address, else unknown' CODEC(ZSTD(1)),
    `validator_count` UInt32 COMMENT 'Active, unslashed validators of the entity at the address' CODEC(ZSTD(1)),
    `effective_balance` UInt64 COMMENT 'Their effective balance in Gwei' CODEC(ZSTD(1)),
    `compounding_validator_count` UInt32 COMMENT 'Those with 0x02 credentials' CODEC(ZSTD(1)),
    `compounding_effective_balance` UInt64 COMMENT 'Effective balance of those with 0x02 credentials in Gwei' CODEC(ZSTD(1)),
    `large_effective_balances` Array(UInt64) COMMENT 'Effective balance in Gwei of each validator with 512 ETH or more, largest first' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `epoch`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, withdrawal_address, entity)
COMMENT 'Active, unslashed 0x01 and 0x02 stake by withdrawal address and entity, for each address and entity holding at least 64 ETH. Rebuilt hourly from the current validator state, so a day holds the state of its last hourly run, there is no history before the table was created, and a missed day is not filled in later. A pair that drops below 64 ETH later in the day keeps a row of zeros';

CREATE TABLE fct_validator_stake_by_withdrawal_address_daily ON CLUSTER '{cluster}'
AS fct_validator_stake_by_withdrawal_address_daily_local
ENGINE = Distributed('{cluster}', currentDatabase(), fct_validator_stake_by_withdrawal_address_daily_local, cityHash64(day_start_date));
