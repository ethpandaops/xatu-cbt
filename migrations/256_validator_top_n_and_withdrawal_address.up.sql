-- ============================================================================
-- fct_validator_top_n_by_attribution_daily
-- ============================================================================
CREATE TABLE fct_validator_top_n_by_attribution_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the UTC day' CODEC(DoubleDelta, ZSTD(1)),
    `epoch` UInt32 COMMENT 'Epoch of the day''s snapshot, the same as fct_validator_stake_by_entity_daily' CODEC(DoubleDelta, ZSTD(1)),
    `top_n` UInt16 COMMENT 'Number of validators ranked: the top N active, unslashed validators by effective balance' CODEC(ZSTD(1)),
    `organisation` LowCardinality(String) COMMENT 'Organisation whose staking product holds the stake, from dim_validator_attribution as of the snapshot epoch, unknown when the validator has none',
    `allocator` LowCardinality(String) COMMENT 'Staking product or protocol module that chose the operator, as organisation',
    `operator_organisation` LowCardinality(String) COMMENT 'Organisation behind the operator, as organisation',
    `operator` String COMMENT 'The single operator running the keys, as organisation' CODEC(ZSTD(1)),
    `principal` LowCardinality(String) COMMENT 'Whose ETH it is, where Stakalytics establishes that it differs from the allocator, as organisation. Current rows of the attribution only',
    `custodian` LowCardinality(String) COMMENT 'Who holds the withdrawal address for another, where Stakalytics establishes it, as organisation. Current rows of the attribution only',
    `validator_count` UInt32 COMMENT 'Validators with this attribution in the top N' CODEC(ZSTD(1)),
    `effective_balance` UInt64 COMMENT 'Their effective balance in Gwei' CODEC(ZSTD(1)),
    `group_validator_count` UInt32 COMMENT 'All active, unslashed validators with this attribution' CODEC(ZSTD(1)),
    `group_effective_balance` UInt64 COMMENT 'Their effective balance in Gwei' CODEC(ZSTD(1)),
    `top_n_effective_balance` UInt64 COMMENT 'Effective balance of the whole top N in Gwei, the same on every row of a day and top_n' CODEC(ZSTD(1)),
    `network_effective_balance` UInt64 COMMENT 'Effective balance of every active, unslashed validator in Gwei, the same on every row of a day' CODEC(ZSTD(1)),
    `min_effective_balance` UInt64 COMMENT 'Smallest effective balance in the top N in Gwei, the same on every row of a day and top_n' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `epoch`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, top_n, organisation, allocator, operator_organisation, operator, principal, custodian)
COMMENT 'Validators and stake by attribution (organisation, allocator, operator organisation, operator, principal and custodian) among the top N active, unslashed validators by effective balance (N of 6,144, 7,168 and 8,192), one snapshot per day. Read the rows of each day''s latest epoch with validator_count > 0: runs that write one day at the same time can leave rows of an earlier snapshot, and an attribution that left the top N keeps a row of zeros. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE fct_validator_top_n_by_attribution_daily ON CLUSTER '{cluster}'
AS fct_validator_top_n_by_attribution_daily_local
ENGINE = Distributed('{cluster}', currentDatabase(), fct_validator_top_n_by_attribution_daily_local, cityHash64(day_start_date));

-- ============================================================================
-- fct_validator_stake_by_withdrawal_address_daily
-- ============================================================================
CREATE TABLE fct_validator_stake_by_withdrawal_address_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC) of the snapshot' CODEC(DoubleDelta, ZSTD(1)),
    `epoch` UInt32 COMMENT 'Epoch of the latest validator snapshot of the day' CODEC(DoubleDelta, ZSTD(1)),
    `epoch_start_date_time` DateTime COMMENT 'Wall clock time when the snapshot epoch started' CODEC(DoubleDelta, ZSTD(1)),
    `withdrawal_address` String COMMENT 'Withdrawal address of 0x01 and 0x02 credentials' CODEC(ZSTD(1)),
    `organisation` LowCardinality(String) COMMENT 'Organisation whose staking product holds the stake, from the current row of dim_validator_attribution, unknown when the validator has none',
    `allocator` LowCardinality(String) COMMENT 'Staking product or protocol module that chose the operator, as organisation',
    `operator_organisation` LowCardinality(String) COMMENT 'Organisation behind the operator, as organisation',
    `operator` String COMMENT 'The single operator running the keys, as organisation' CODEC(ZSTD(1)),
    `principal` LowCardinality(String) COMMENT 'Whose ETH it is, where Stakalytics establishes that it differs from the allocator, as organisation. Current rows of the attribution only',
    `custodian` LowCardinality(String) COMMENT 'Who holds the withdrawal address for another, where Stakalytics establishes it, as organisation. Current rows of the attribution only',
    `validator_count` UInt32 COMMENT 'Active, unslashed validators with this attribution at the address' CODEC(ZSTD(1)),
    `effective_balance` UInt64 COMMENT 'Their effective balance in Gwei' CODEC(ZSTD(1)),
    `compounding_validator_count` UInt32 COMMENT 'Those with 0x02 credentials' CODEC(ZSTD(1)),
    `compounding_effective_balance` UInt64 COMMENT 'Effective balance of those with 0x02 credentials in Gwei' CODEC(ZSTD(1)),
    `large_effective_balances` Array(UInt64) COMMENT 'Effective balance in Gwei of each validator with 512 ETH or more, largest first' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `epoch`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, withdrawal_address, organisation, allocator, operator_organisation, operator, principal, custodian)
COMMENT 'Active, unslashed 0x01 and 0x02 stake by withdrawal address and attribution (organisation, allocator, operator organisation, operator, principal and custodian), for each such group holding at least 64 ETH. Rebuilt hourly from the current validator state, so a day holds the state of its last hourly run, there is no history before the table was created, and a missed day is not filled in later. A group that drops below 64 ETH later in the day keeps a row of zeros. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE fct_validator_stake_by_withdrawal_address_daily ON CLUSTER '{cluster}'
AS fct_validator_stake_by_withdrawal_address_daily_local
ENGINE = Distributed('{cluster}', currentDatabase(), fct_validator_stake_by_withdrawal_address_daily_local, cityHash64(day_start_date));
