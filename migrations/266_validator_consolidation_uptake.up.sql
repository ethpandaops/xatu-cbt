-- ============================================================================
-- fct_validator_consolidation_uptake_by_entity_daily
-- ============================================================================
CREATE TABLE fct_validator_consolidation_uptake_by_entity_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC) whose end the stake is from' CODEC(DoubleDelta, ZSTD(1)),
    `organisation` String COMMENT 'Organisation whose staking product holds the stake, from the current row of dim_validator_attribution, unknown when not attributed' CODEC(ZSTD(1)),
    `operator_organisation` String COMMENT 'Organisation that runs the validator keys, as organisation' CODEC(ZSTD(1)),
    `consolidatable_effective_balance` UInt64 COMMENT 'Effective balance in Gwei of validators under 512 ETH that had yet to be consolidated: active, not leaving, without 0x00 credentials, and sharing a withdrawal address and attribution with another. Zero for a group whose validators under 512 ETH average 64 ETH or more' CODEC(ZSTD(1)),
    `queued_effective_balance` UInt64 COMMENT 'Effective balance in Gwei of sources under 64 ETH in consolidations that were queued' CODEC(ZSTD(1)),
    `requested_effective_balance_next_28d` UInt64 COMMENT 'Effective balance in Gwei of sources under 64 ETH in consolidations asked for over the 28 days after the day' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, organisation, operator_organisation)
COMMENT 'Stake each organisation and operator organisation could still consolidate at the end of a day, and how much of it was asked to be consolidated over the 28 days after. Written once those 28 days are over. An entity a recount drops keeps a row of zeros. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE fct_validator_consolidation_uptake_by_entity_daily ON CLUSTER '{cluster}'
AS fct_validator_consolidation_uptake_by_entity_daily_local
ENGINE = Distributed('{cluster}', currentDatabase(), fct_validator_consolidation_uptake_by_entity_daily_local, cityHash64(day_start_date, organisation, operator_organisation));

-- ============================================================================
-- fct_validator_stake_movement_daily
-- ============================================================================
CREATE TABLE fct_validator_stake_movement_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `active_validator_count` UInt32 COMMENT 'Active validators at the end of the day, exiting and slashed ones included' CODEC(ZSTD(1)),
    `active_effective_balance` UInt64 COMMENT 'Their effective balance in Gwei' CODEC(ZSTD(1)),
    `deposit_amount` UInt64 COMMENT 'Gwei deposited that day, for new validators and top-ups, from fct_validator_operation_daily' CODEC(ZSTD(1)),
    `exit_effective_balance` Nullable(UInt64) COMMENT 'Effective balance in Gwei of validators that started to exit that day, from fct_validator_exit_by_entity_daily. NULL before Electra, where that table starts' CODEC(ZSTD(1)),
    `requested_consolidation_effective_balance` UInt64 COMMENT 'Effective balance in Gwei of sources under 64 ETH in consolidations asked for that day' CODEC(ZSTD(1)),
    `activated_effective_balances` Array(UInt64) COMMENT 'Effective balance in Gwei at the end of the day of the validators activated that day, then of those activated each of the 14 days before it' CODEC(ZSTD(1)),
    `activated_large_effective_balances` Array(UInt64) COMMENT 'The part of it in validators holding 1,024 ETH or more, in the same order' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date)
COMMENT 'Active stake at the end of each day, stake deposited, starting to exit and, in validators under 64 ETH, asked to be consolidated that day, and how large the validators activated over the last two weeks have grown';

CREATE TABLE fct_validator_stake_movement_daily ON CLUSTER '{cluster}'
AS fct_validator_stake_movement_daily_local
ENGINE = Distributed('{cluster}', currentDatabase(), fct_validator_stake_movement_daily_local, cityHash64(day_start_date));
