-- Recreates the dropped tables empty, as their models are gone and the data cannot be restored.

CREATE TABLE fct_slot_summary_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `slot` UInt32 COMMENT 'The slot number' CODEC(DoubleDelta, ZSTD(1)),
    `slot_start_date_time` DateTime COMMENT 'The wall clock time when the slot started' CODEC(DoubleDelta, ZSTD(1)),
    `epoch` UInt32 COMMENT 'The epoch number containing the slot' CODEC(DoubleDelta, ZSTD(1)),
    `epoch_start_date_time` DateTime COMMENT 'The wall clock time when the epoch started' CODEC(DoubleDelta, ZSTD(1)),
    `status` LowCardinality(String) COMMENT 'canonical when the block is on the finalized chain, missed when no block was proposed, orphaned when the head saw a block the chain did not keep (before the head data starts an orphaned slot shows as missed)',
    `block_root` Nullable(String) COMMENT 'The beacon block root, NULL for a missed slot' CODEC(ZSTD(1)),
    `proposer_validator_index` UInt32 COMMENT 'The validator index of the proposer' CODEC(ZSTD(1)),
    `entity` Nullable(String) COMMENT 'The staking entity of the proposer, from its current dim_node mapping, NULL when unknown' CODEC(ZSTD(1)),
    `block_number` Nullable(UInt32) COMMENT 'The execution block number, NULL for a missed slot or a block without an execution payload' CODEC(DoubleDelta, ZSTD(1)),
    `gas_used` Nullable(UInt64) COMMENT 'Execution gas used by the block, NULL for a missed slot' CODEC(ZSTD(1)),
    `gas_limit` Nullable(UInt64) COMMENT 'Execution gas limit of the block, NULL for a missed slot' CODEC(ZSTD(1)),
    `transaction_count` Nullable(UInt32) COMMENT 'Number of transactions in the block, NULL for a missed slot' CODEC(ZSTD(1)),
    `blob_count` Nullable(UInt32) COMMENT 'Number of blobs in the block, NULL for a missed or orphaned slot' CODEC(ZSTD(1)),
    `consensus_client` Nullable(String) COMMENT 'Consensus client of the proposer, parsed from the block graffiti (unknown when the graffiti does not say), NULL for a missed or orphaned slot' CODEC(ZSTD(1)),
    `execution_client` Nullable(String) COMMENT 'Execution client of the proposer, parsed from the block graffiti (unknown when the graffiti does not say), NULL for a missed or orphaned slot' CODEC(ZSTD(1)),
    INDEX idx_status status TYPE set(8) GRANULARITY 1,
    INDEX idx_entity entity TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_proposer proposer_validator_index TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_consensus_client consensus_client TYPE set(32) GRANULARITY 1,
    INDEX idx_execution_client execution_client TYPE set(32) GRANULARITY 1,
    PROJECTION p_by_slot
    (
        SELECT *
        ORDER BY slot
    )
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(slot_start_date_time)
ORDER BY slot_start_date_time
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'One row per slot from fct_block_proposer: proposed, missed or orphaned, the proposer and entity, the block number, gas, transactions, blobs and the proposer clients from the graffiti. MEV relays, builder and value are in int_block_mev_canonical';

CREATE TABLE fct_slot_summary ON CLUSTER '{cluster}' AS fct_slot_summary_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_slot_summary_local,
    cityHash64(slot_start_date_time)
)
COMMENT 'One row per slot from fct_block_proposer: proposed, missed or orphaned, the proposer and entity, the block number, gas, transactions, blobs and the proposer clients from the graffiti. MEV relays, builder and value are in int_block_mev_canonical';

CREATE TABLE fct_block_graffiti_head_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `slot` UInt32 COMMENT 'The slot number of the block' CODEC(DoubleDelta, ZSTD(1)),
    `slot_start_date_time` DateTime COMMENT 'The wall clock time when the slot started' CODEC(DoubleDelta, ZSTD(1)),
    `epoch` UInt32 COMMENT 'The epoch number containing the slot' CODEC(DoubleDelta, ZSTD(1)),
    `epoch_start_date_time` DateTime COMMENT 'The wall clock time when the epoch started' CODEC(DoubleDelta, ZSTD(1)),
    `block_root` String COMMENT 'The root of the beacon block, one of possibly several at the slot on the unfinalized chain' CODEC(ZSTD(1)),
    `proposer_index` UInt32 COMMENT 'The validator index of the block proposer' CODEC(ZSTD(1)),
    `graffiti_text` String COMMENT 'The block graffiti decoded as UTF-8 with trailing null bytes removed, from the sentries, or from cannon for blocks the sentries recorded before they kept graffiti' CODEC(ZSTD(1)),
    `graffiti_format` LowCardinality(String) COMMENT 'Which graffiti format identified the clients, as in fct_block_graffiti: codes_full, codes_long, codes_short, codes_min, version_string, rocketpool, none or empty' CODEC(ZSTD(1)),
    `consensus_client` LowCardinality(String) COMMENT 'Consensus client named by the graffiti, e.g. lighthouse, or unknown' CODEC(ZSTD(1)),
    `consensus_client_version` LowCardinality(String) COMMENT 'Consensus client version from a version_string graffiti, empty when the graffiti carries none' CODEC(ZSTD(1)),
    `consensus_client_commit` LowCardinality(String) COMMENT 'Consensus client commit prefix carried by the graffiti, empty when the graffiti carries none' CODEC(ZSTD(1)),
    `execution_client` LowCardinality(String) COMMENT 'Execution client named by the graffiti, e.g. geth, or unknown' CODEC(ZSTD(1)),
    `execution_client_commit` LowCardinality(String) COMMENT 'Execution client commit prefix carried by the graffiti, empty when the graffiti carries none' CODEC(ZSTD(1)),
    `entity` LowCardinality(String) COMMENT 'Staking entity of the proposer from dim_node, empty when the validator has none' CODEC(ZSTD(1)),
    PROJECTION p_by_slot
    (
        SELECT *
        ORDER BY slot
    )
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(slot_start_date_time)
ORDER BY (slot_start_date_time, block_root)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Graffiti of every block of the unfinalized chain with the consensus and execution clients it names, parsed as fct_block_graffiti does. Forks may put several block roots at one slot';

CREATE TABLE fct_block_graffiti_head ON CLUSTER '{cluster}' AS fct_block_graffiti_head_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_graffiti_head_local,
    cityHash64(slot_start_date_time, block_root)
)
COMMENT 'Graffiti of every block of the unfinalized chain with the consensus and execution clients it names, parsed as fct_block_graffiti does. Forks may put several block roots at one slot';

CREATE TABLE fct_validator_count_by_entity_by_status_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the day period' CODEC(DoubleDelta, ZSTD(1)),
    `entity` LowCardinality(String) COMMENT 'Entity name from dim_node mapping' CODEC(ZSTD(1)),
    `status` LowCardinality(String) COMMENT 'Validator status (active_ongoing, pending_queued, etc)' CODEC(ZSTD(1)),
    `validator_count` UInt32 COMMENT 'Number of validators with this status for this entity on this day' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(day_start_date)
ORDER BY (day_start_date, entity, status)
COMMENT 'Daily validator count by entity and status, derived from canonical_beacon_validators joined with dim_node';

CREATE TABLE fct_validator_count_by_entity_by_status_daily ON CLUSTER '{cluster}' AS fct_validator_count_by_entity_by_status_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_validator_count_by_entity_by_status_daily_local,
    cityHash64(day_start_date, entity)
)
COMMENT 'Daily validator count by entity and status, derived from canonical_beacon_validators joined with dim_node';

CREATE TABLE dim_rocketpool_node_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `node_operator` String COMMENT 'The Rocket Pool node operator address, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `timezone` String COMMENT 'The self-reported timezone location string (e.g. Europe/London), empty if unknown' CODEC(ZSTD(1)),
    `registered_date_time` DateTime COMMENT 'Wall clock time the node registered with Rocket Pool' CODEC(DoubleDelta, ZSTD(1)),
    `minipool_count` UInt32 COMMENT 'Total number of minipools ever created by this node operator' CODEC(ZSTD(1)),
    `active_minipool_count` UInt32 COMMENT 'Number of minipools created minus destroyed for this node operator' CODEC(ZSTD(1)),
    `megapool_validator_count` UInt32 COMMENT 'Number of Saturn megapool validators for this node operator' CODEC(ZSTD(1)),
    `validator_count` UInt32 COMMENT 'Total number of beacon chain validators (minipool and megapool) linked to this node operator' CODEC(ZSTD(1)),
    `rpl_staked_wei` UInt256 COMMENT 'Net RPL staked in wei (lifetime staked minus withdrawn), derived from events' CODEC(ZSTD(1)),
    `in_smoothing_pool` Bool COMMENT 'Whether the node operator is currently registered for the smoothing pool',
    `first_seen_date_time` DateTime COMMENT 'Wall clock time of the node operators earliest observed Rocket Pool activity' CODEC(DoubleDelta, ZSTD(1)),
    `last_activity_date_time` DateTime COMMENT 'Wall clock time of the node operators latest observed minipool or megapool activity' CODEC(DoubleDelta, ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(first_seen_date_time)
ORDER BY node_operator
COMMENT 'Rocket Pool node operators with timezone, RPL stake, smoothing pool membership and minipool/validator counts';

CREATE TABLE dim_rocketpool_node ON CLUSTER '{cluster}' AS dim_rocketpool_node_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    dim_rocketpool_node_local,
    cityHash64(node_operator)
)
COMMENT 'Rocket Pool node operators with timezone, RPL stake, smoothing pool membership and minipool/validator counts';

CREATE TABLE int_rocketpool_node_event_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `event_name` LowCardinality(String) COMMENT 'Node event name: node_registered, rpl_staked, rpl_withdrawn or smoothing_pool_state_changed',
    `node_address` String COMMENT 'The Rocket Pool node operator address, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `rpl_amount_wei` UInt256 COMMENT 'RPL amount in wei for rpl_staked/rpl_withdrawn events, otherwise 0' CODEC(ZSTD(1)),
    `smoothing_state` Bool COMMENT 'Smoothing pool membership state for smoothing_pool_state_changed events, otherwise false',
    `event_block_number` UInt64 COMMENT 'Execution block number the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `event_date_time` DateTime COMMENT 'Wall clock time of the block the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `log_index` UInt32 COMMENT 'Log index of the event within the block' CODEC(DoubleDelta, ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(event_date_time)
ORDER BY (event_name, node_address, event_block_number, log_index)
COMMENT 'Rocket Pool node lifecycle events (registration, RPL stake/withdraw, smoothing pool) decoded from execution layer logs';

CREATE TABLE int_rocketpool_node_event ON CLUSTER '{cluster}' AS int_rocketpool_node_event_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_rocketpool_node_event_local,
    cityHash64(event_name, node_address)
)
COMMENT 'Rocket Pool node lifecycle events (registration, RPL stake/withdraw, smoothing pool) decoded from execution layer logs';

CREATE TABLE int_rocketpool_node_timezone_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `node_address` String COMMENT 'The Rocket Pool node operator address, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `timezone` String COMMENT 'The self-reported timezone location string (e.g. Europe/London)' CODEC(ZSTD(1)),
    `set_block_number` UInt64 COMMENT 'Execution block number the timezone was set in' CODEC(DoubleDelta, ZSTD(1)),
    `set_date_time` DateTime COMMENT 'Wall clock time of the block the timezone was set in' CODEC(DoubleDelta, ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(set_date_time)
ORDER BY (node_address, set_block_number)
COMMENT 'Rocket Pool node timezone locations decoded from registerNode/setTimezoneLocation calldata';

CREATE TABLE int_rocketpool_node_timezone ON CLUSTER '{cluster}' AS int_rocketpool_node_timezone_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_rocketpool_node_timezone_local,
    cityHash64(node_address)
)
COMMENT 'Rocket Pool node timezone locations decoded from registerNode/setTimezoneLocation calldata';
