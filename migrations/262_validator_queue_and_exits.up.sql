-- ============================================================================
-- fct_validator_queue_by_withdrawal_address_daily
-- ============================================================================
CREATE TABLE fct_validator_queue_by_withdrawal_address_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC) of the snapshot' CODEC(DoubleDelta, ZSTD(1)),
    `epoch` UInt32 COMMENT 'Epoch of the latest validator snapshot of the day' CODEC(DoubleDelta, ZSTD(1)),
    `epoch_start_date_time` DateTime COMMENT 'Wall clock time when the snapshot epoch started' CODEC(DoubleDelta, ZSTD(1)),
    `withdrawal_address` String COMMENT 'Withdrawal address of 0x01 and 0x02 credentials, empty for 0x00' CODEC(ZSTD(1)),
    `organisation` LowCardinality(String) COMMENT 'Organisation whose staking product holds the stake, from the current row of dim_validator_attribution, unknown when the validator has none',
    `allocator` LowCardinality(String) COMMENT 'Staking product or protocol module that chose the operator, as organisation',
    `operator_organisation` LowCardinality(String) COMMENT 'Organisation behind the operator, as organisation',
    `operator` String COMMENT 'The single operator running the keys, as organisation' CODEC(ZSTD(1)),
    `principal` LowCardinality(String) COMMENT 'Whose ETH it is, where Stakalytics establishes that it differs from the allocator, as organisation. Current rows of the attribution only',
    `custodian` LowCardinality(String) COMMENT 'Who holds the withdrawal address for another, where Stakalytics establishes it, as organisation. Current rows of the attribution only',
    `exit_count` UInt32 COMMENT 'Active, unslashed validators waiting to exit, without the sources of queued consolidations' CODEC(ZSTD(1)),
    `exit_effective_balance` UInt64 COMMENT 'Their effective balance in Gwei' CODEC(ZSTD(1)),
    `exit_large_effective_balances` Array(UInt64) COMMENT 'Effective balance in Gwei of each of them with 512 ETH or more, largest first' CODEC(ZSTD(1)),
    `consolidation_source_count` UInt32 COMMENT 'Queued consolidations whose source has this attribution at the address' CODEC(ZSTD(1)),
    `consolidation_source_effective_balance` UInt64 COMMENT 'Effective balance of those sources in Gwei' CODEC(ZSTD(1)),
    `active_consolidation_source_count` UInt32 COMMENT 'Those sources that are still active. The others have exited and wait to be withdrawable' CODEC(ZSTD(1)),
    `active_consolidation_source_effective_balance` UInt64 COMMENT 'Effective balance of the sources that are still active in Gwei' CODEC(ZSTD(1)),
    `consolidation_target_count` UInt32 COMMENT 'Queued consolidations whose target has this attribution at the address' CODEC(ZSTD(1)),
    `consolidation_target_effective_balance` UInt64 COMMENT 'Effective balance of their sources in Gwei, the stake those targets are due to receive' CODEC(ZSTD(1)),
    `deposit_count` UInt32 COMMENT 'Pending deposits, for new validators and top-ups' CODEC(ZSTD(1)),
    `deposit_amount` UInt64 COMMENT 'Their amount in Gwei' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `epoch`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, withdrawal_address, organisation, allocator, operator_organisation, operator, principal, custodian)
COMMENT 'Stake waiting in the validator queues by withdrawal address and attribution (organisation, allocator, operator organisation, operator, principal and custodian): validators waiting to exit, queued consolidations by source and by target, and pending deposits. A pending deposit for a pubkey with no validator yet takes the attribution that holds most stake at its withdrawal address. Rebuilt hourly from the current validator state, so a day holds the state of its last hourly run, there is no history before the table was created, and a missed day is not filled in later. A group that leaves the queues later in the day keeps a row of zeros. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0), changed and combined with other sources';

CREATE TABLE fct_validator_queue_by_withdrawal_address_daily ON CLUSTER '{cluster}'
AS fct_validator_queue_by_withdrawal_address_daily_local
ENGINE = Distributed('{cluster}', currentDatabase(), fct_validator_queue_by_withdrawal_address_daily_local, cityHash64(day_start_date));

-- ============================================================================
-- fct_validator_exit_by_entity_daily
-- ============================================================================
CREATE TABLE fct_validator_exit_by_entity_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC) of the blocks that included the exits' CODEC(DoubleDelta, ZSTD(1)),
    `organisation` String COMMENT 'Organisation whose staking product holds the stake, from dim_validator_attribution as of the epoch, unknown when not attributed' CODEC(ZSTD(1)),
    `operator_organisation` String COMMENT 'Organisation that runs the validator keys, from dim_validator_attribution as of the epoch, unknown when not attributed' CODEC(ZSTD(1)),
    `voluntary_exit_count` UInt32 COMMENT 'Validators whose exit a signed voluntary exit started' CODEC(ZSTD(1)),
    `voluntary_exit_effective_balance` UInt64 COMMENT 'Their effective balance in Gwei in the epoch of the block' CODEC(ZSTD(1)),
    `exit_request_count` UInt32 COMMENT 'Validators whose exit a request from their withdrawal address started' CODEC(ZSTD(1)),
    `exit_request_effective_balance` UInt64 COMMENT 'Their effective balance in Gwei in the epoch of the block' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, organisation, operator_organisation)
COMMENT 'Validators that started to exit each day and their stake, by organisation and operator organisation, split by how the exit was started. Consolidation sources and slashed validators are not counted. An entity a recount drops keeps a row of zeros. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0), changed and combined with other sources';

CREATE TABLE fct_validator_exit_by_entity_daily ON CLUSTER '{cluster}'
AS fct_validator_exit_by_entity_daily_local
ENGINE = Distributed('{cluster}', currentDatabase(), fct_validator_exit_by_entity_daily_local, cityHash64(day_start_date, organisation, operator_organisation));
