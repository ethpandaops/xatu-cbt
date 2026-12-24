-- ============================================================================
-- int_validator_pq_registration_request
-- ============================================================================
CREATE TABLE int_validator_pq_registration_request_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt32 COMMENT 'Execution block that included the request' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block, which is the start of its slot' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that made the request' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the log in the block. The consensus layer processes requests in the order of block_number and log_index' CODEC(ZSTD(1)),
    `source_address` String COMMENT 'Address that called the contract, lowercase 0x-prefixed. The contract does not check that it is the withdrawal address of the validator' CODEC(ZSTD(1)),
    `validator_pubkey` String COMMENT 'BLS public key of the validator the request is for, lowercase 0x-prefixed. The contract does not check that it exists' CODEC(ZSTD(1)),
    `kind` LowCardinality(String) COMMENT 'What the request asks for: registration of a post-quantum key, or consolidation into another validator at the fork',
    `pq_pubkey` String COMMENT 'Post-quantum public key a registration asks to register (40 bytes), lowercase 0x-prefixed, empty for a consolidation' CODEC(ZSTD(1)),
    `target_pubkey` String COMMENT 'BLS public key of the validator a consolidation names as its target, lowercase 0x-prefixed, empty for a registration' CODEC(ZSTD(1)),
    `sweep_threshold` UInt16 COMMENT 'Sweep threshold in ETH the request asks for, as sent. Zero when unset and for a consolidation' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(block_date_time)
ORDER BY (block_number, log_index)
COMMENT 'Requests logged by the validator PQ registration contract (EIP-8483), one row per log: to register a post-quantum key for a validator, or to consolidate it into another at the fork. A log only means that the contract accepted the call. The consensus layer processes the request later and may refuse it, so a request here is not a registered validator';

CREATE TABLE int_validator_pq_registration_request ON CLUSTER '{cluster}'
AS int_validator_pq_registration_request_local
ENGINE = Distributed('{cluster}', currentDatabase(), int_validator_pq_registration_request_local, cityHash64(block_number));

-- ============================================================================
-- fct_validator_pq_registration_by_withdrawal_address_daily
-- ============================================================================
CREATE TABLE fct_validator_pq_registration_by_withdrawal_address_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC) of the snapshot' CODEC(DoubleDelta, ZSTD(1)),
    `epoch` UInt32 COMMENT 'Epoch of the latest validator snapshot of the day' CODEC(DoubleDelta, ZSTD(1)),
    `epoch_start_date_time` DateTime COMMENT 'Wall clock time when the snapshot epoch started. Requests from earlier blocks are counted' CODEC(DoubleDelta, ZSTD(1)),
    `withdrawal_address` String COMMENT 'Withdrawal address of 0x01 and 0x02 credentials' CODEC(ZSTD(1)),
    `organisation` LowCardinality(String) COMMENT 'Organisation whose staking product holds the stake, from the current row of dim_validator_attribution, unknown when the validator has none',
    `allocator` LowCardinality(String) COMMENT 'Staking product or protocol module that chose the operator, as organisation',
    `operator_organisation` LowCardinality(String) COMMENT 'Organisation behind the operator, as organisation',
    `operator` String COMMENT 'The single operator running the keys, as organisation' CODEC(ZSTD(1)),
    `principal` LowCardinality(String) COMMENT 'Whose ETH it is, where Stakalytics establishes that it differs from the allocator, as organisation. Current rows of the attribution only',
    `custodian` LowCardinality(String) COMMENT 'Who holds the withdrawal address for another, where Stakalytics establishes it, as organisation. Current rows of the attribution only',
    `active_validator_count` UInt32 COMMENT 'Active, unslashed validators with this attribution at the address, including those waiting to exit' CODEC(ZSTD(1)),
    `active_effective_balance` UInt64 COMMENT 'Their effective balance in Gwei' CODEC(ZSTD(1)),
    `registered_validator_count` UInt32 COMMENT 'Active validators that have not started to exit and whose latest valid request registers a key for themselves, by our evaluation of the logged requests, not the beacon state' CODEC(ZSTD(1)),
    `registered_effective_balance` UInt64 COMMENT 'Their effective balance in Gwei now, before any consolidation' CODEC(ZSTD(1)),
    `consolidation_source_count` UInt32 COMMENT 'Active validators whose latest valid request consolidates them into a registered target at the fork, by the same evaluation. The target may be in another group' CODEC(ZSTD(1)),
    `consolidation_source_effective_balance` UInt64 COMMENT 'Their effective balance in Gwei now' CODEC(ZSTD(1)),
    `consolidation_moved_effective_balance` UInt64 COMMENT 'The part of it in Gwei that fits under the caps of their targets. The rest stays with the sources' CODEC(ZSTD(1)),
    `consolidation_target_effective_balance` UInt64 COMMENT 'Effective balance in Gwei the registered validators of this group receive at the fork, from sources in any group' CODEC(ZSTD(1)),
    `ignored_request_count` UInt32 COMMENT 'Requests naming a validator of this group, from any sender, that the consensus layer would refuse or that would not apply at the fork, by the same evaluation. Valid requests a later one replaced are not counted' CODEC(ZSTD(1)),
    `planned_effective_balances` Array(UInt64) COMMENT 'Effective balance in Gwei after the consolidations of the fork, of each registered validator that then holds more than 32 ETH, largest first. The other registered validators hold 32 ETH or less each: registered_effective_balance + consolidation_target_effective_balance minus the sum of this array in total' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `epoch`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, withdrawal_address, organisation, allocator, operator_organisation, operator, principal, custodian)
COMMENT 'Validators that would be registered with a post-quantum key (EIP-8483), and validators that would be consolidated into them at the fork, by withdrawal address and attribution (organisation, allocator, operator organisation, operator, principal and custodian), for groups that have either. This is our evaluation of the requests the contract logged, by the rules of the consensus layer and against the current validator state, not the registrations in the beacon state. Rebuilt hourly, so a day holds the state of its last hourly run, there is no history before the table was created, and a missed day is not filled in later. A group that loses its last one later in the day keeps a row with zero of both. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE fct_validator_pq_registration_by_withdrawal_address_daily ON CLUSTER '{cluster}'
AS fct_validator_pq_registration_by_withdrawal_address_daily_local
ENGINE = Distributed('{cluster}', currentDatabase(), fct_validator_pq_registration_by_withdrawal_address_daily_local, cityHash64(day_start_date));
