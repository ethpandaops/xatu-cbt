-- Recreates the dropped tables empty, as their models are gone and the data cannot be restored.

CREATE TABLE fct_validator_stake_by_entity_group_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `entity_group` LowCardinality(String) COMMENT 'Group of staking entities run under one protocol: lido is every entity whose name contains lido (lido itself, the curated *_lido operators, the csm_operator*_lido Community Staking operators and the lidox* Simple DVT clusters)' CODEC(ZSTD(1)),
    `credential_type` LowCardinality(String) COMMENT 'Withdrawal credential prefix at the snapshot: 0x00, 0x01 or 0x02' CODEC(ZSTD(1)),
    `entity_count` UInt32 COMMENT 'Entities of the group with active validators of this credential type on the day' CODEC(ZSTD(1)),
    `active_validator_count` UInt32 COMMENT 'Active validators (active_ongoing, active_exiting, active_slashed)' CODEC(ZSTD(1)),
    `active_effective_balance` UInt64 COMMENT 'Sum of active validators\' effective balance in Gwei (active stake)' CODEC(ZSTD(1)),
    `active_balance` UInt64 COMMENT 'Sum of active validators\' balance in Gwei' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, entity_group, credential_type)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Active validators and stake per entity group and withdrawal credential type, one snapshot per day: the sum of the member entities in fct_validator_stake_by_entity_daily. Only entities in a group have rows';

CREATE TABLE fct_validator_stake_by_entity_group_daily ON CLUSTER '{cluster}' AS fct_validator_stake_by_entity_group_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_validator_stake_by_entity_group_daily_local,
    cityHash64(day_start_date, entity_group)
)
COMMENT 'Active validators and stake per entity group and withdrawal credential type, one snapshot per day: the sum of the member entities in fct_validator_stake_by_entity_daily. Only entities in a group have rows';

CREATE TABLE fct_attestation_vote_correctness_by_entity_group_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the day period' CODEC(DoubleDelta, ZSTD(1)),
    `entity_group` LowCardinality(String) COMMENT 'Group of staking entities run under one protocol: lido is every entity whose name contains lido (lido itself, the curated *_lido operators, the csm_operator*_lido Community Staking operators and the lidox* Simple DVT clusters)' CODEC(ZSTD(1)),
    `entity_count` UInt32 COMMENT 'Entities of the group with attestation duties in the day' CODEC(ZSTD(1)),
    `total_duties` UInt64 COMMENT 'Attestation duties' CODEC(ZSTD(1)),
    `attested_count` UInt64 COMMENT 'Attestations included on the finalized chain' CODEC(ZSTD(1)),
    `missed_count` UInt64 COMMENT 'Attestations missed: duties with no attestation included on the finalized chain' CODEC(ZSTD(1)),
    `head_correct_count` UInt64 COMMENT 'Head votes that were correct' CODEC(ZSTD(1)),
    `target_correct_count` UInt64 COMMENT 'Target votes that were correct' CODEC(ZSTD(1)),
    `source_correct_count` UInt64 COMMENT 'Source votes that were correct, from attestations seen on gossip' CODEC(ZSTD(1)),
    `avg_inclusion_distance` Nullable(Float64) COMMENT 'Mean inclusion distance in slots per included attestation, NULL when there were none' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(day_start_date)
ORDER BY (day_start_date, entity_group)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Daily attestation liveness, vote correctness and inclusion per entity group on the finalized chain: the sum of the member entities in fct_attestation_vote_correctness_by_entity_daily. Only entities in a group have rows';

CREATE TABLE fct_attestation_vote_correctness_by_entity_group_daily ON CLUSTER '{cluster}' AS fct_attestation_vote_correctness_by_entity_group_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_attestation_vote_correctness_by_entity_group_daily_local,
    cityHash64(day_start_date, entity_group)
)
COMMENT 'Daily attestation liveness, vote correctness and inclusion per entity group on the finalized chain: the sum of the member entities in fct_attestation_vote_correctness_by_entity_daily. Only entities in a group have rows';

CREATE TABLE fct_block_proposal_by_entity_group_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the day period' CODEC(DoubleDelta, ZSTD(1)),
    `entity_group` LowCardinality(String) COMMENT 'Group of staking entities run under one protocol: lido is every entity whose name contains lido (lido itself, the curated *_lido operators, the csm_operator*_lido Community Staking operators and the lidox* Simple DVT clusters)' CODEC(ZSTD(1)),
    `entity_count` UInt32 COMMENT 'Entities of the group with a proposal in the day' CODEC(ZSTD(1)),
    `block_count` UInt32 COMMENT 'Canonical blocks proposed' CODEC(ZSTD(1)),
    `mev_block_count` UInt32 COMMENT 'Canonical blocks an external builder built: delivered by an MEV-Boost relay before Gloas, won with a builder bid from Gloas on (ePBS). The rest were built by the proposer, or before Gloas by no known relay' CODEC(ZSTD(1)),
    `avg_mev_value_eth` Nullable(Float64) COMMENT 'Mean value of the externally built blocks in ETH: the relay-reported value before Gloas, the winning bid plus its trusted execution payment from Gloas on. NULL when there were none' CODEC(ZSTD(1)),
    `orphaned_block_count` UInt32 COMMENT 'Blocks proposed that did not make the finalized chain' CODEC(ZSTD(1)),
    `missed_slot_count` UInt32 COMMENT 'Slots the group was scheduled to propose where no block was seen' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(day_start_date)
ORDER BY (day_start_date, entity_group)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Daily block proposals per entity group on the finalized chain: the sum of the member entities in fct_block_proposal_by_entity_daily. Proposals due are block_count + orphaned_block_count + missed_slot_count. Only entities in a group have rows';

CREATE TABLE fct_block_proposal_by_entity_group_daily ON CLUSTER '{cluster}' AS fct_block_proposal_by_entity_group_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_proposal_by_entity_group_daily_local,
    cityHash64(day_start_date, entity_group)
)
COMMENT 'Daily block proposals per entity group on the finalized chain: the sum of the member entities in fct_block_proposal_by_entity_daily. Proposals due are block_count + orphaned_block_count + missed_slot_count. Only entities in a group have rows';

CREATE TABLE fct_block_graffiti_client_by_entity_group_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the day period' CODEC(DoubleDelta, ZSTD(1)),
    `entity_group` LowCardinality(String) COMMENT 'Group of staking entities run under one protocol: lido is every entity whose name contains lido (lido itself, the curated *_lido operators, the csm_operator*_lido Community Staking operators and the lidox* Simple DVT clusters)' CODEC(ZSTD(1)),
    `consensus_client` LowCardinality(String) COMMENT 'Consensus client named by the block graffiti, or unknown' CODEC(ZSTD(1)),
    `execution_client` LowCardinality(String) COMMENT 'Execution client named by the block graffiti, or unknown' CODEC(ZSTD(1)),
    `entity_count` UInt32 COMMENT 'Entities of the group with a block from this consensus and execution client pair in the day' CODEC(ZSTD(1)),
    `block_count` UInt32 COMMENT 'Number of canonical blocks in the day from the group with this consensus and execution client pair' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(day_start_date)
ORDER BY (day_start_date, entity_group, consensus_client, execution_client)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Daily canonical block counts per entity group and consensus and execution client pair named by block graffiti: the sum of the member entities in fct_block_graffiti_client_by_entity_daily. Only entities in a group have rows';

CREATE TABLE fct_block_graffiti_client_by_entity_group_daily ON CLUSTER '{cluster}' AS fct_block_graffiti_client_by_entity_group_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_graffiti_client_by_entity_group_daily_local,
    cityHash64(day_start_date, entity_group, consensus_client, execution_client)
)
COMMENT 'Daily canonical block counts per entity group and consensus and execution client pair named by block graffiti: the sum of the member entities in fct_block_graffiti_client_by_entity_daily. Only entities in a group have rows';

CREATE TABLE fct_block_graffiti_client_version_by_entity_group_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the day period' CODEC(DoubleDelta, ZSTD(1)),
    `entity_group` LowCardinality(String) COMMENT 'Group of staking entities run under one protocol: lido is every entity whose name contains lido (lido itself, the curated *_lido operators, the csm_operator*_lido Community Staking operators and the lidox* Simple DVT clusters)' CODEC(ZSTD(1)),
    `layer` LowCardinality(String) COMMENT 'Client layer: consensus or execution' CODEC(ZSTD(1)),
    `client` LowCardinality(String) COMMENT 'Client named by the block graffiti, or unknown' CODEC(ZSTD(1)),
    `version` LowCardinality(String) COMMENT 'Release version the graffiti resolves to, else the version it states, empty when unresolved' CODEC(ZSTD(1)),
    `commit_prefix` LowCardinality(String) COMMENT 'Commit prefix from the graffiti, lowercase, empty when there is none' CODEC(ZSTD(1)),
    `release_status` LowCardinality(String) COMMENT 'How the version was resolved, see the table comment for values' CODEC(ZSTD(1)),
    `entity_count` UInt32 COMMENT 'Entities of the group with a block of this client, version and release status in the day' CODEC(ZSTD(1)),
    `block_count` UInt32 COMMENT 'Number of canonical blocks with this client, version and release status' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(day_start_date)
ORDER BY (day_start_date, entity_group, layer, client, version, commit_prefix, release_status)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Daily canonical block counts per entity group, the sum of the member entities in fct_block_graffiti_client_version_by_entity_daily, per consensus and execution client release resolved from block graffiti. Each block counts once per layer. release_status: commit_match (the commit is a release tag commit agreeing with any version the graffiti states), commit_untagged (a default or release branch commit between tags, version is the release it builds on, else the stated version, empty for a development build with no recent tag), commit_mismatch (the commit resolves to another release than the stated version, which some clients leave stale, version is the commit release), commit_ambiguous (the prefix matches several commits), commit_unmatched (no release or branch commit, a custom or fork build), commit_short (a 2 character commit), commit_zero (an all-zero commit), version_match or version_unmatched (a version string with no commit, matched to a release tag or not), codes_min (client codes without commits), no_commit (no version information) or none (unknown client). Rows whose commit does not resolve keep the version the graffiti states. Rows with neither have an empty version. Only entities in a group have rows';

CREATE TABLE fct_block_graffiti_client_version_by_entity_group_daily ON CLUSTER '{cluster}' AS fct_block_graffiti_client_version_by_entity_group_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_graffiti_client_version_by_entity_group_daily_local,
    cityHash64(day_start_date, entity_group, layer, client, version, commit_prefix, release_status)
)
COMMENT 'Daily canonical block counts per entity group, the sum of the member entities in fct_block_graffiti_client_version_by_entity_daily, per consensus and execution client release resolved from block graffiti. Each block counts once per layer. release_status: commit_match (the commit is a release tag commit agreeing with any version the graffiti states), commit_untagged (a default or release branch commit between tags, version is the release it builds on, else the stated version, empty for a development build with no recent tag), commit_mismatch (the commit resolves to another release than the stated version, which some clients leave stale, version is the commit release), commit_ambiguous (the prefix matches several commits), commit_unmatched (no release or branch commit, a custom or fork build), commit_short (a 2 character commit), commit_zero (an all-zero commit), version_match or version_unmatched (a version string with no commit, matched to a release tag or not), codes_min (client codes without commits), no_commit (no version information) or none (unknown client). Rows whose commit does not resolve keep the version the graffiti states. Rows with neither have an empty version. Only entities in a group have rows';

CREATE TABLE fct_block_graffiti_client_by_entity_weekly_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `week_start_date` Date COMMENT 'Start of the week period (Monday, UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `entity` LowCardinality(String) COMMENT 'Staking entity of the proposer from dim_node, empty when the validator has none' CODEC(ZSTD(1)),
    `consensus_client` LowCardinality(String) COMMENT 'Consensus client named by the block graffiti, or unknown' CODEC(ZSTD(1)),
    `execution_client` LowCardinality(String) COMMENT 'Execution client named by the block graffiti, or unknown' CODEC(ZSTD(1)),
    `block_count` UInt32 COMMENT 'Number of canonical blocks in the week from this entity with this consensus and execution client pair' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfYear(week_start_date)
ORDER BY (week_start_date, entity, consensus_client, execution_client)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Weekly (Monday to Sunday, UTC) canonical block counts per proposer entity and consensus and execution client pair named by block graffiti';

CREATE TABLE fct_block_graffiti_client_by_entity_weekly ON CLUSTER '{cluster}' AS fct_block_graffiti_client_by_entity_weekly_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_graffiti_client_by_entity_weekly_local,
    cityHash64(week_start_date, entity, consensus_client, execution_client)
)
COMMENT 'Weekly (Monday to Sunday, UTC) canonical block counts per proposer entity and consensus and execution client pair named by block graffiti';

CREATE TABLE fct_validator_count_by_entity_by_status_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the day period' CODEC(DoubleDelta, ZSTD(1)),
    `entity` LowCardinality(String) COMMENT 'Organisation from dim_validator_attribution as of the day, unknown when not attributed' CODEC(ZSTD(1)),
    `status` LowCardinality(String) COMMENT 'Validator status (active_ongoing, pending_queued, etc)' CODEC(ZSTD(1)),
    `validator_count` UInt32 COMMENT 'Number of validators with this status for this entity on this day' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(day_start_date)
ORDER BY (day_start_date, entity, status)
COMMENT 'Daily validator count by organisation and status, from canonical_beacon_validators and dim_validator_attribution. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE fct_validator_count_by_entity_by_status_daily ON CLUSTER '{cluster}' AS fct_validator_count_by_entity_by_status_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_validator_count_by_entity_by_status_daily_local,
    cityHash64(day_start_date, entity)
)
COMMENT 'Daily validator count by organisation and status, from canonical_beacon_validators and dim_validator_attribution. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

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
