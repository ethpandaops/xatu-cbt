-- Restores the entity tables, the five entity group tables and fct_block_graffiti_client_by_entity_weekly as they
-- were. Their coverage is reset again so CBT rebuilds them from the restored models.

DROP TABLE IF EXISTS dim_validator_label ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS dim_validator_label_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_validator_stake_by_label_daily ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_validator_stake_by_label_daily_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS dim_validator_attribution ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS dim_validator_attribution_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS dim_entity_alias ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS dim_entity_alias_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS dim_entity_address_seed ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS dim_entity_address_seed_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS dim_stakalytics_entity ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS dim_stakalytics_entity_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS int_validator_attribution_stakalytics ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS int_validator_attribution_stakalytics_local ON CLUSTER '{cluster}' SYNC;

DROP TABLE IF EXISTS fct_block_proposer_entity ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_block_proposer_entity_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_block_graffiti ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_block_graffiti_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS int_block_graffiti_release ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS int_block_graffiti_release_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_block_proposer_by_entity ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_block_proposer_by_entity_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_attestation_liveness_by_entity ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_attestation_liveness_by_entity_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_attestation_liveness_by_entity_head ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_attestation_liveness_by_entity_head_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_attestation_vote_correctness_by_entity_hourly ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_attestation_vote_correctness_by_entity_hourly_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_attestation_vote_correctness_by_entity_daily ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_attestation_vote_correctness_by_entity_daily_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_validator_consolidation_by_entity_daily ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_validator_consolidation_by_entity_daily_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_validator_stake_by_entity_daily ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_validator_stake_by_entity_daily_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_validator_performance_by_entity_rolling ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_validator_performance_by_entity_rolling_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_block_proposal_by_entity_daily ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_block_proposal_by_entity_daily_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_block_graffiti_client_by_entity_daily ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_block_graffiti_client_by_entity_daily_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_block_graffiti_client_by_entity_hourly ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_block_graffiti_client_by_entity_hourly_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_block_graffiti_client_version_by_entity_daily ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_block_graffiti_client_version_by_entity_daily_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_block_graffiti_client_version_by_entity_hourly ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_block_graffiti_client_version_by_entity_hourly_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_block_graffiti_client_version_by_entity_weekly ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_block_graffiti_client_version_by_entity_weekly_local ON CLUSTER '{cluster}' SYNC;

CREATE TABLE fct_block_proposer_entity_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `slot` UInt32 COMMENT 'The slot number' CODEC(DoubleDelta, ZSTD(1)),
    `slot_start_date_time` DateTime COMMENT 'The wall clock time when the slot started' CODEC(DoubleDelta, ZSTD(1)),
    `epoch` UInt32 COMMENT 'The epoch number containing the slot' CODEC(DoubleDelta, ZSTD(1)),
    `epoch_start_date_time` DateTime COMMENT 'The wall clock time when the epoch started' CODEC(DoubleDelta, ZSTD(1)),
    `entity` Nullable(String) COMMENT 'The entity that proposed the block' CODEC(ZSTD(1)),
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
COMMENT 'Block proposer entity for the unfinalized chain';

CREATE TABLE fct_block_proposer_entity ON CLUSTER '{cluster}' AS fct_block_proposer_entity_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_proposer_entity_local,
    cityHash64(slot_start_date_time)
)
COMMENT 'Block proposer entity for the unfinalized chain';

CREATE TABLE fct_block_graffiti_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `slot` UInt32 COMMENT 'The slot number of the block' CODEC(DoubleDelta, ZSTD(1)),
    `slot_start_date_time` DateTime COMMENT 'The wall clock time when the slot started' CODEC(DoubleDelta, ZSTD(1)),
    `epoch` UInt32 COMMENT 'The epoch number containing the slot' CODEC(DoubleDelta, ZSTD(1)),
    `epoch_start_date_time` DateTime COMMENT 'The wall clock time when the epoch started' CODEC(DoubleDelta, ZSTD(1)),
    `block_root` String COMMENT 'The root of the canonical beacon block' CODEC(ZSTD(1)),
    `proposer_index` UInt32 COMMENT 'The validator index of the block proposer' CODEC(ZSTD(1)),
    `graffiti_text` String COMMENT 'The block graffiti decoded as UTF-8 with trailing null bytes removed' CODEC(ZSTD(1)),
    `graffiti_format` LowCardinality(String) COMMENT 'Which graffiti format identified the clients: codes_full, codes_long, codes_short or codes_min (client version codes with 8, 4, 2 or no commit characters), version_string (a client default such as Lighthouse/v8.2.3-6db6ae9), rocketpool (the Rocket Pool smartnode default RP-<EL><CL> v<version>), none (unrecognised text) or empty' CODEC(ZSTD(1)),
    `consensus_client` LowCardinality(String) COMMENT 'Consensus client named by the graffiti, e.g. lighthouse, or unknown' CODEC(ZSTD(1)),
    `consensus_client_version` LowCardinality(String) COMMENT 'Consensus client version from a version_string graffiti, e.g. v8.2.3, empty when the graffiti carries none' CODEC(ZSTD(1)),
    `consensus_client_commit` LowCardinality(String) COMMENT 'Consensus client commit prefix carried by the graffiti, empty when the graffiti carries none' CODEC(ZSTD(1)),
    `execution_client` LowCardinality(String) COMMENT 'Execution client named by the graffiti, e.g. geth, or unknown' CODEC(ZSTD(1)),
    `execution_client_commit` LowCardinality(String) COMMENT 'Execution client commit prefix carried by the graffiti, empty when the graffiti carries none' CODEC(ZSTD(1)),
    `entity` LowCardinality(String) COMMENT 'Staking entity of the proposer from dim_node (ethseer on public networks), empty when the validator has none' CODEC(ZSTD(1)),
    PROJECTION p_by_slot
    (
        SELECT *
        ORDER BY
            slot,
            block_root
    )
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(slot_start_date_time)
ORDER BY (slot_start_date_time, block_root)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Canonical beacon block graffiti with the consensus and execution clients it names, parsed from the engine API client version codes or client default graffiti';

CREATE TABLE fct_block_graffiti ON CLUSTER '{cluster}' AS fct_block_graffiti_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_graffiti_local,
    cityHash64(slot_start_date_time, block_root)
)
COMMENT 'Canonical beacon block graffiti with the consensus and execution clients it names, parsed from the engine API client version codes or client default graffiti';

CREATE TABLE int_block_graffiti_release_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `slot` UInt32 COMMENT 'The slot number of the block' CODEC(DoubleDelta, ZSTD(1)),
    `slot_start_date_time` DateTime COMMENT 'The wall clock time when the slot started' CODEC(DoubleDelta, ZSTD(1)),
    `epoch` UInt32 COMMENT 'The epoch number containing the slot' CODEC(DoubleDelta, ZSTD(1)),
    `epoch_start_date_time` DateTime COMMENT 'The wall clock time when the epoch started' CODEC(DoubleDelta, ZSTD(1)),
    `block_root` String COMMENT 'The root of the canonical beacon block' CODEC(ZSTD(1)),
    `proposer_index` UInt32 COMMENT 'The validator index of the block proposer' CODEC(ZSTD(1)),
    `entity` LowCardinality(String) COMMENT 'Staking entity of the proposer from dim_node, empty when the validator has none' CODEC(ZSTD(1)),
    `graffiti_format` LowCardinality(String) COMMENT 'Graffiti format from fct_block_graffiti that identified the clients' CODEC(ZSTD(1)),
    `consensus_client` LowCardinality(String) COMMENT 'Consensus client named by the graffiti, e.g. lighthouse, or unknown' CODEC(ZSTD(1)),
    `consensus_client_version` LowCardinality(String) COMMENT 'Consensus client release version from dim_client_release (or the release a branch commit builds on), else the version the graffiti states, empty when unresolved' CODEC(ZSTD(1)),
    `consensus_client_commit` LowCardinality(String) COMMENT 'Consensus client commit prefix from the graffiti, lowercase, empty when there is none' CODEC(ZSTD(1)),
    `consensus_client_release_status` LowCardinality(String) COMMENT 'How the consensus client version was resolved, see the table comment for values' CODEC(ZSTD(1)),
    `execution_client` LowCardinality(String) COMMENT 'Execution client named by the graffiti, e.g. geth, or unknown' CODEC(ZSTD(1)),
    `execution_client_version` LowCardinality(String) COMMENT 'Execution client release version from dim_client_release (or the release a branch commit builds on), empty when unresolved' CODEC(ZSTD(1)),
    `execution_client_commit` LowCardinality(String) COMMENT 'Execution client commit prefix from the graffiti, lowercase, empty when there is none' CODEC(ZSTD(1)),
    `execution_client_release_status` LowCardinality(String) COMMENT 'How the execution client version was resolved, see the table comment for values' CODEC(ZSTD(1)),
    PROJECTION p_by_slot
    (
        SELECT *
        ORDER BY
            slot,
            block_root
    )
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(slot_start_date_time)
ORDER BY (slot_start_date_time, block_root)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Canonical blocks with the client releases their graffiti resolves to, resolved like the Lab slot page. release_status: commit_match (the commit is a release tag commit agreeing with any version the graffiti states), commit_untagged (a default or release branch commit between tags, version is the release it builds on, else the stated version, empty for a development build with no recent tag), commit_mismatch (the commit resolves to another release than the stated version, which some clients leave stale, version is the commit release), commit_ambiguous (the prefix matches several commits), commit_unmatched (no release or branch commit, a custom or fork build), commit_short (a 2 character commit), commit_zero (an all-zero commit), version_match or version_unmatched (a version string with no commit, matched to a release tag or not), codes_min (client codes without commits), no_commit (no version information) or none (unknown client). Rows whose commit does not resolve keep the version the graffiti states. Rows with neither have an empty version';

CREATE TABLE int_block_graffiti_release ON CLUSTER '{cluster}' AS int_block_graffiti_release_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_block_graffiti_release_local,
    cityHash64(slot_start_date_time, block_root)
)
COMMENT 'Canonical blocks with the client releases their graffiti resolves to, resolved like the Lab slot page. release_status: commit_match (the commit is a release tag commit agreeing with any version the graffiti states), commit_untagged (a default or release branch commit between tags, version is the release it builds on, else the stated version, empty for a development build with no recent tag), commit_mismatch (the commit resolves to another release than the stated version, which some clients leave stale, version is the commit release), commit_ambiguous (the prefix matches several commits), commit_unmatched (no release or branch commit, a custom or fork build), commit_short (a 2 character commit), commit_zero (an all-zero commit), version_match or version_unmatched (a version string with no commit, matched to a release tag or not), codes_min (client codes without commits), no_commit (no version information) or none (unknown client). Rows whose commit does not resolve keep the version the graffiti states. Rows with neither have an empty version';

CREATE TABLE fct_block_proposer_by_entity_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `slot` UInt32 COMMENT 'The slot number' CODEC(DoubleDelta, ZSTD(1)),
    `slot_start_date_time` DateTime COMMENT 'The wall clock time when the slot started' CODEC(DoubleDelta, ZSTD(1)),
    `epoch` UInt32 COMMENT 'The epoch number containing the slot' CODEC(DoubleDelta, ZSTD(1)),
    `epoch_start_date_time` DateTime COMMENT 'The wall clock time when the epoch started' CODEC(DoubleDelta, ZSTD(1)),
    `entity` LowCardinality(String) COMMENT 'Staking entity of the scheduled proposer in dim_node, or unknown' CODEC(ZSTD(1)),
    `proposer_validator_index` UInt32 COMMENT 'The validator index of the scheduled proposer' CODEC(ZSTD(1)),
    `block_root` Nullable(String) COMMENT 'The beacon block root, NULL when the slot was missed' CODEC(ZSTD(1)),
    `status` LowCardinality(String) COMMENT 'canonical, orphaned (a block was seen but is not on the finalized chain) or missed (no block was seen)' CODEC(ZSTD(1)),
    PROJECTION p_by_entity
    (
        SELECT *
        ORDER BY
            entity,
            slot_start_date_time
    )
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(slot_start_date_time)
ORDER BY slot_start_date_time
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Every slot of the finalized chain with the staking entity of its scheduled proposer and how the proposal ended: canonical, orphaned or missed. Validators map to their current entity in dim_node, and validators it does not name are unknown';

CREATE TABLE fct_block_proposer_by_entity ON CLUSTER '{cluster}' AS fct_block_proposer_by_entity_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_proposer_by_entity_local,
    cityHash64(slot_start_date_time)
)
COMMENT 'Every slot of the finalized chain with the staking entity of its scheduled proposer and how the proposal ended: canonical, orphaned or missed. Validators map to their current entity in dim_node, and validators it does not name are unknown';

CREATE TABLE fct_attestation_liveness_by_entity_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `slot` UInt32 COMMENT 'The slot number' CODEC(DoubleDelta, ZSTD(1)),
    `slot_start_date_time` DateTime COMMENT 'The wall clock time when the slot started' CODEC(DoubleDelta, ZSTD(1)),
    `epoch` UInt32 COMMENT 'The epoch number containing the slot' CODEC(DoubleDelta, ZSTD(1)),
    `epoch_start_date_time` DateTime COMMENT 'The wall clock time when the epoch started' CODEC(DoubleDelta, ZSTD(1)),
    `entity` String COMMENT 'The entity (staking provider) associated with the validators, unknown if not mapped' CODEC(ZSTD(1)),
    `attestation_count` UInt32 COMMENT 'Number of attestations for this entity' CODEC(ZSTD(1)),
    `missed_count` UInt32 COMMENT 'Number of missed attestations for this entity' CODEC(ZSTD(1)),
    PROJECTION p_by_slot
    (
        SELECT *
        ORDER BY slot
    )
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(slot_start_date_time)
ORDER BY (slot_start_date_time, entity)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Attestation liveness aggregated by entity, preferring settled canonical participation over the real-time head view. One row per (slot, entity) with counts for both attested and missed attestations.';

CREATE TABLE fct_attestation_liveness_by_entity ON CLUSTER '{cluster}' AS fct_attestation_liveness_by_entity_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_attestation_liveness_by_entity_local,
    cityHash64(slot)
)
COMMENT 'Attestation liveness aggregated by entity, preferring settled canonical participation over the real-time head view. One row per (slot, entity) with counts for both attested and missed attestations.';

CREATE TABLE fct_attestation_liveness_by_entity_head_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `slot` UInt32 COMMENT 'The slot number' CODEC(DoubleDelta, ZSTD(1)),
    `slot_start_date_time` DateTime COMMENT 'The wall clock time when the slot started' CODEC(DoubleDelta, ZSTD(1)),
    `epoch` UInt32 COMMENT 'The epoch number containing the slot' CODEC(DoubleDelta, ZSTD(1)),
    `epoch_start_date_time` DateTime COMMENT 'The wall clock time when the epoch started' CODEC(DoubleDelta, ZSTD(1)),
    `entity` String COMMENT 'The entity (staking provider) associated with the validators, unknown if not mapped' CODEC(ZSTD(1)),
    `attestation_count` UInt32 COMMENT 'Number of attestations for this entity' CODEC(ZSTD(1)),
    `missed_count` UInt32 COMMENT 'Number of missed attestations for this entity' CODEC(ZSTD(1)),
    PROJECTION p_by_slot
    (
        SELECT *
        ORDER BY slot
    )
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(slot_start_date_time)
ORDER BY (slot_start_date_time, entity)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Attestation liveness aggregated by entity for the head chain. One row per (slot, entity) with counts for both attested and missed attestations.';

CREATE TABLE fct_attestation_liveness_by_entity_head ON CLUSTER '{cluster}' AS fct_attestation_liveness_by_entity_head_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_attestation_liveness_by_entity_head_local,
    cityHash64(slot)
)
COMMENT 'Attestation liveness aggregated by entity for the head chain. One row per (slot, entity) with counts for both attested and missed attestations.';

CREATE TABLE fct_attestation_vote_correctness_by_entity_hourly_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `hour_start_date_time` DateTime COMMENT 'Start of the hour period' CODEC(DoubleDelta, ZSTD(1)),
    `entity` LowCardinality(String) COMMENT 'Staking entity of the validators in dim_node, or unknown' CODEC(ZSTD(1)),
    `validator_count` UInt32 COMMENT 'Validators of the entity with attestation duties in the hour' CODEC(ZSTD(1)),
    `total_duties` UInt64 COMMENT 'Attestation duties' CODEC(ZSTD(1)),
    `attested_count` UInt64 COMMENT 'Attestations included on the finalized chain' CODEC(ZSTD(1)),
    `missed_count` UInt64 COMMENT 'Attestations missed: duties with no attestation included on the finalized chain' CODEC(ZSTD(1)),
    `head_correct_count` UInt64 COMMENT 'Head votes that were correct' CODEC(ZSTD(1)),
    `target_correct_count` UInt64 COMMENT 'Target votes that were correct' CODEC(ZSTD(1)),
    `source_correct_count` UInt64 COMMENT 'Source votes that were correct, from attestations seen on gossip' CODEC(ZSTD(1)),
    `avg_inclusion_distance` Nullable(Float64) COMMENT 'Mean inclusion distance in slots per included attestation, NULL when there were none' CODEC(ZSTD(1)),
    PROJECTION p_by_entity
    (
        SELECT *
        ORDER BY
            entity,
            hour_start_date_time
    )
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(hour_start_date_time)
ORDER BY (hour_start_date_time, entity)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Hourly attestation liveness, vote correctness and inclusion per staking entity on the finalized chain. Duties are total_duties = attested_count + missed_count. Validators map to their current entity in dim_node, and validators it does not name are unknown, so the rows of an hour sum to the whole network';

CREATE TABLE fct_attestation_vote_correctness_by_entity_hourly ON CLUSTER '{cluster}' AS fct_attestation_vote_correctness_by_entity_hourly_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_attestation_vote_correctness_by_entity_hourly_local,
    cityHash64(hour_start_date_time, entity)
)
COMMENT 'Hourly attestation liveness, vote correctness and inclusion per staking entity on the finalized chain. Duties are total_duties = attested_count + missed_count. Validators map to their current entity in dim_node, and validators it does not name are unknown, so the rows of an hour sum to the whole network';

CREATE TABLE fct_attestation_vote_correctness_by_entity_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the day period' CODEC(DoubleDelta, ZSTD(1)),
    `entity` LowCardinality(String) COMMENT 'Staking entity of the validators in dim_node, or unknown' CODEC(ZSTD(1)),
    `validator_count` UInt32 COMMENT 'Most validators of the entity with attestation duties in one hour of the day' CODEC(ZSTD(1)),
    `total_duties` UInt64 COMMENT 'Attestation duties' CODEC(ZSTD(1)),
    `attested_count` UInt64 COMMENT 'Attestations included on the finalized chain' CODEC(ZSTD(1)),
    `missed_count` UInt64 COMMENT 'Attestations missed: duties with no attestation included on the finalized chain' CODEC(ZSTD(1)),
    `head_correct_count` UInt64 COMMENT 'Head votes that were correct' CODEC(ZSTD(1)),
    `target_correct_count` UInt64 COMMENT 'Target votes that were correct' CODEC(ZSTD(1)),
    `source_correct_count` UInt64 COMMENT 'Source votes that were correct, from attestations seen on gossip' CODEC(ZSTD(1)),
    `avg_inclusion_distance` Nullable(Float64) COMMENT 'Mean inclusion distance in slots per included attestation, NULL when there were none' CODEC(ZSTD(1)),
    PROJECTION p_by_entity
    (
        SELECT *
        ORDER BY
            entity,
            day_start_date
    )
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(day_start_date)
ORDER BY (day_start_date, entity)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Daily attestation liveness, vote correctness and inclusion per staking entity on the finalized chain. Duties are total_duties = attested_count + missed_count. Validators map to their current entity in dim_node, and validators it does not name are unknown, so the rows of a day sum to the whole network';

CREATE TABLE fct_attestation_vote_correctness_by_entity_daily ON CLUSTER '{cluster}' AS fct_attestation_vote_correctness_by_entity_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_attestation_vote_correctness_by_entity_daily_local,
    cityHash64(day_start_date, entity)
)
COMMENT 'Daily attestation liveness, vote correctness and inclusion per staking entity on the finalized chain. Duties are total_duties = attested_count + missed_count. Validators map to their current entity in dim_node, and validators it does not name are unknown, so the rows of a day sum to the whole network';

CREATE TABLE fct_validator_consolidation_by_entity_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `entity` String COMMENT 'Entity of the validator the stake left, from dim_node as it is today, or unknown' CODEC(ZSTD(1)),
    `consolidated_count` UInt32 COMMENT 'Consolidations the queue processed during the day whose source had 0x01 credentials' CODEC(ZSTD(1)),
    `consolidated_effective_balance` UInt64 COMMENT 'Effective balance those sources moved onto 0x02 targets, in Gwei, excluding slashed sources' CODEC(ZSTD(1)),
    `merged_count` UInt32 COMMENT 'Consolidations the queue processed during the day whose source already had 0x02 credentials' CODEC(ZSTD(1)),
    `merged_effective_balance` UInt64 COMMENT 'Effective balance those sources merged into other 0x02 validators, in Gwei, excluding slashed sources' CODEC(ZSTD(1)),
    `switched_count` UInt32 COMMENT 'Validators that switched to 0x02 credentials in a block of the day' CODEC(ZSTD(1)),
    `switched_effective_balance` UInt64 COMMENT 'Effective balance of those validators in the epoch they switched, in Gwei' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, entity)
COMMENT 'Stake each entity moved onto 0x02 credentials each day, by the entity of the validator it left: consolidations from 0x01 sources, merges of 0x02 sources, and switches';

CREATE TABLE fct_validator_consolidation_by_entity_daily ON CLUSTER '{cluster}' AS fct_validator_consolidation_by_entity_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_validator_consolidation_by_entity_daily_local,
    cityHash64(day_start_date, entity)
)
COMMENT 'Stake each entity moved onto 0x02 credentials each day, by the entity of the validator it left: consolidations from 0x01 sources, merges of 0x02 sources, and switches';

CREATE TABLE fct_validator_stake_by_entity_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `epoch` UInt32 COMMENT 'Epoch of the snapshot: the last epoch of the day, or the latest epoch for today' CODEC(DoubleDelta, ZSTD(1)),
    `epoch_start_date_time` DateTime COMMENT 'Wall clock time when the snapshot epoch started' CODEC(DoubleDelta, ZSTD(1)),
    `entity` String COMMENT 'Entity label from dim_node as it is today, or unknown' CODEC(ZSTD(1)),
    `credential_type` LowCardinality(String) COMMENT 'Withdrawal credential prefix at the snapshot: 0x00, 0x01 or 0x02',
    `active_validator_count` UInt32 COMMENT 'Active validators (active_ongoing, active_exiting, active_slashed)' CODEC(ZSTD(1)),
    `active_effective_balance` UInt64 COMMENT 'Sum of active validators\' effective balance in Gwei (active stake)' CODEC(ZSTD(1)),
    `active_balance` UInt64 COMMENT 'Sum of active validators\' balance in Gwei' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', epoch)
PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, entity, credential_type)
COMMENT 'Active validators and stake by entity and withdrawal credential type, one snapshot per day';

CREATE TABLE fct_validator_stake_by_entity_daily ON CLUSTER '{cluster}' AS fct_validator_stake_by_entity_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_validator_stake_by_entity_daily_local,
    cityHash64(day_start_date)
)
COMMENT 'Active validators and stake by entity and withdrawal credential type, one snapshot per day';

CREATE TABLE fct_validator_performance_by_entity_rolling_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `period` LowCardinality(String) COMMENT 'Rolling period: 24h (the last 24 complete hours), 7d, 30d, 90d or 1y (the last complete UTC days), or all (every day with data)' CODEC(ZSTD(1)),
    `entity` LowCardinality(String) COMMENT 'Staking entity of the validators in dim_node, or unknown' CODEC(ZSTD(1)),
    `period_start_date_time` DateTime COMMENT 'Start of the period, or of the data when it starts later' CODEC(ZSTD(1)),
    `period_end_date_time` DateTime COMMENT 'End of the period, exclusive' CODEC(ZSTD(1)),
    `total_duties` UInt64 COMMENT 'Attestation duties' CODEC(ZSTD(1)),
    `attested_count` UInt64 COMMENT 'Attestations included on the finalized chain' CODEC(ZSTD(1)),
    `missed_count` UInt64 COMMENT 'Attestations missed: duties with no attestation included on the finalized chain' CODEC(ZSTD(1)),
    `head_correct_count` UInt64 COMMENT 'Head votes that were correct' CODEC(ZSTD(1)),
    `target_correct_count` UInt64 COMMENT 'Target votes that were correct' CODEC(ZSTD(1)),
    `source_correct_count` UInt64 COMMENT 'Source votes that were correct, from attestations seen on gossip' CODEC(ZSTD(1)),
    `avg_inclusion_distance` Nullable(Float64) COMMENT 'Mean inclusion distance in slots per included attestation, NULL when there were none' CODEC(ZSTD(1)),
    `block_count` UInt32 COMMENT 'Canonical blocks proposed' CODEC(ZSTD(1)),
    `mev_block_count` UInt32 COMMENT 'Canonical blocks an external builder built: delivered by an MEV-Boost relay before Gloas, won with a builder bid from Gloas on (ePBS). The rest were built by the proposer, or before Gloas by no known relay' CODEC(ZSTD(1)),
    `avg_mev_value_eth` Nullable(Float64) COMMENT 'Mean value of the externally built blocks in ETH: the relay-reported value before Gloas, the winning bid plus its trusted execution payment from Gloas on. NULL when there were none' CODEC(ZSTD(1)),
    `orphaned_block_count` UInt32 COMMENT 'Blocks proposed that did not make the finalized chain' CODEC(ZSTD(1)),
    `missed_slot_count` UInt32 COMMENT 'Slots the entity was scheduled to propose where no block was seen' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
ORDER BY (period, entity)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Attestation and block proposal performance per staking entity over rolling periods, refreshed every 30 minutes: one row per period and entity with duties or proposals in it. 24h sums fct_attestation_vote_correctness_by_entity_hourly and fct_block_proposer_by_entity over the last 24 complete hours. The day periods sum fct_attestation_vote_correctness_by_entity_daily and fct_block_proposal_by_entity_daily over the last complete UTC days. The rows of a period sum to the whole network';

CREATE TABLE fct_validator_performance_by_entity_rolling ON CLUSTER '{cluster}' AS fct_validator_performance_by_entity_rolling_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_validator_performance_by_entity_rolling_local,
    cityHash64(period, entity)
)
COMMENT 'Attestation and block proposal performance per staking entity over rolling periods, refreshed every 30 minutes: one row per period and entity with duties or proposals in it. 24h sums fct_attestation_vote_correctness_by_entity_hourly and fct_block_proposer_by_entity over the last 24 complete hours. The day periods sum fct_attestation_vote_correctness_by_entity_daily and fct_block_proposal_by_entity_daily over the last complete UTC days. The rows of a period sum to the whole network';

CREATE TABLE fct_block_proposal_by_entity_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the day period' CODEC(DoubleDelta, ZSTD(1)),
    `entity` LowCardinality(String) COMMENT 'Staking entity of the scheduled proposer in dim_node, or unknown' CODEC(ZSTD(1)),
    `block_count` UInt32 COMMENT 'Canonical blocks proposed' CODEC(ZSTD(1)),
    `mev_block_count` UInt32 COMMENT 'Canonical blocks an external builder built: delivered by an MEV-Boost relay before Gloas, won with a builder bid from Gloas on (ePBS). The rest were built by the proposer, or before Gloas by no known relay' CODEC(ZSTD(1)),
    `avg_mev_value_eth` Nullable(Float64) COMMENT 'Mean value of the externally built blocks in ETH: the relay-reported value before Gloas, the winning bid plus its trusted execution payment from Gloas on. NULL when there were none' CODEC(ZSTD(1)),
    `orphaned_block_count` UInt32 COMMENT 'Blocks proposed that did not make the finalized chain' CODEC(ZSTD(1)),
    `missed_slot_count` UInt32 COMMENT 'Slots the entity was scheduled to propose where no block was seen' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(day_start_date)
ORDER BY (day_start_date, entity)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Daily block proposals per staking entity on the finalized chain: canonical blocks, MEV share and value, orphaned blocks and missed slots. Proposals due are block_count + orphaned_block_count + missed_slot_count. Validators map to their current entity in dim_node, and validators it does not name are unknown, so the rows of a day sum to the whole network';

CREATE TABLE fct_block_proposal_by_entity_daily ON CLUSTER '{cluster}' AS fct_block_proposal_by_entity_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_proposal_by_entity_daily_local,
    cityHash64(day_start_date, entity)
)
COMMENT 'Daily block proposals per staking entity on the finalized chain: canonical blocks, MEV share and value, orphaned blocks and missed slots. Proposals due are block_count + orphaned_block_count + missed_slot_count. Validators map to their current entity in dim_node, and validators it does not name are unknown, so the rows of a day sum to the whole network';

CREATE TABLE fct_block_graffiti_client_by_entity_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the day period' CODEC(DoubleDelta, ZSTD(1)),
    `entity` LowCardinality(String) COMMENT 'Staking entity of the proposer from dim_node, empty when the validator has none' CODEC(ZSTD(1)),
    `consensus_client` LowCardinality(String) COMMENT 'Consensus client named by the block graffiti, or unknown' CODEC(ZSTD(1)),
    `execution_client` LowCardinality(String) COMMENT 'Execution client named by the block graffiti, or unknown' CODEC(ZSTD(1)),
    `block_count` UInt32 COMMENT 'Number of canonical blocks in the day from this entity with this consensus and execution client pair' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(day_start_date)
ORDER BY (day_start_date, entity, consensus_client, execution_client)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Daily canonical block counts per proposer entity and consensus and execution client pair named by block graffiti';

CREATE TABLE fct_block_graffiti_client_by_entity_daily ON CLUSTER '{cluster}' AS fct_block_graffiti_client_by_entity_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_graffiti_client_by_entity_daily_local,
    cityHash64(day_start_date, entity, consensus_client, execution_client)
)
COMMENT 'Daily canonical block counts per proposer entity and consensus and execution client pair named by block graffiti';

CREATE TABLE fct_block_graffiti_client_by_entity_hourly_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `hour_start_date_time` DateTime COMMENT 'The wall clock time at the start of the hour' CODEC(DoubleDelta, ZSTD(1)),
    `entity` LowCardinality(String) COMMENT 'Staking entity of the proposer from dim_node, empty when the validator has none' CODEC(ZSTD(1)),
    `consensus_client` LowCardinality(String) COMMENT 'Consensus client named by the block graffiti, or unknown' CODEC(ZSTD(1)),
    `execution_client` LowCardinality(String) COMMENT 'Execution client named by the block graffiti, or unknown' CODEC(ZSTD(1)),
    `block_count` UInt32 COMMENT 'Number of canonical blocks in the hour from this entity with this consensus and execution client pair' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(hour_start_date_time)
ORDER BY (hour_start_date_time, entity, consensus_client, execution_client)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Hourly canonical block counts per proposer entity and consensus and execution client pair named by block graffiti';

CREATE TABLE fct_block_graffiti_client_by_entity_hourly ON CLUSTER '{cluster}' AS fct_block_graffiti_client_by_entity_hourly_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_graffiti_client_by_entity_hourly_local,
    cityHash64(hour_start_date_time, entity, consensus_client, execution_client)
)
COMMENT 'Hourly canonical block counts per proposer entity and consensus and execution client pair named by block graffiti';

CREATE TABLE fct_block_graffiti_client_version_by_entity_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the day period' CODEC(DoubleDelta, ZSTD(1)),
    `entity` LowCardinality(String) COMMENT 'Staking entity of the proposer from dim_node, empty when the validator has none' CODEC(ZSTD(1)),
    `layer` LowCardinality(String) COMMENT 'Client layer: consensus or execution' CODEC(ZSTD(1)),
    `client` LowCardinality(String) COMMENT 'Client named by the block graffiti, or unknown' CODEC(ZSTD(1)),
    `version` LowCardinality(String) COMMENT 'Release version the graffiti resolves to, else the version it states, empty when unresolved' CODEC(ZSTD(1)),
    `commit_prefix` LowCardinality(String) COMMENT 'Commit prefix from the graffiti, lowercase, empty when there is none' CODEC(ZSTD(1)),
    `release_status` LowCardinality(String) COMMENT 'How the version was resolved, see the table comment for values' CODEC(ZSTD(1)),
    `block_count` UInt32 COMMENT 'Number of canonical blocks with this client, version and release status' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(day_start_date)
ORDER BY (day_start_date, entity, layer, client, version, commit_prefix, release_status)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Daily canonical block counts per staking entity, per consensus and execution client release resolved from block graffiti. Each block counts once per layer. release_status: commit_match (the commit is a release tag commit agreeing with any version the graffiti states), commit_untagged (a default or release branch commit between tags, version is the release it builds on, else the stated version, empty for a development build with no recent tag), commit_mismatch (the commit resolves to another release than the stated version, which some clients leave stale, version is the commit release), commit_ambiguous (the prefix matches several commits), commit_unmatched (no release or branch commit, a custom or fork build), commit_short (a 2 character commit), commit_zero (an all-zero commit), version_match or version_unmatched (a version string with no commit, matched to a release tag or not), codes_min (client codes without commits), no_commit (no version information) or none (unknown client). Rows whose commit does not resolve keep the version the graffiti states. Rows with neither have an empty version';

CREATE TABLE fct_block_graffiti_client_version_by_entity_daily ON CLUSTER '{cluster}' AS fct_block_graffiti_client_version_by_entity_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_graffiti_client_version_by_entity_daily_local,
    cityHash64(day_start_date, entity, layer, client, version, commit_prefix, release_status)
)
COMMENT 'Daily canonical block counts per staking entity, per consensus and execution client release resolved from block graffiti. Each block counts once per layer. release_status: commit_match (the commit is a release tag commit agreeing with any version the graffiti states), commit_untagged (a default or release branch commit between tags, version is the release it builds on, else the stated version, empty for a development build with no recent tag), commit_mismatch (the commit resolves to another release than the stated version, which some clients leave stale, version is the commit release), commit_ambiguous (the prefix matches several commits), commit_unmatched (no release or branch commit, a custom or fork build), commit_short (a 2 character commit), commit_zero (an all-zero commit), version_match or version_unmatched (a version string with no commit, matched to a release tag or not), codes_min (client codes without commits), no_commit (no version information) or none (unknown client). Rows whose commit does not resolve keep the version the graffiti states. Rows with neither have an empty version';

CREATE TABLE fct_block_graffiti_client_version_by_entity_hourly_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `hour_start_date_time` DateTime COMMENT 'Start of the hour period' CODEC(DoubleDelta, ZSTD(1)),
    `entity` LowCardinality(String) COMMENT 'Staking entity of the proposer from dim_node, empty when the validator has none' CODEC(ZSTD(1)),
    `layer` LowCardinality(String) COMMENT 'Client layer: consensus or execution' CODEC(ZSTD(1)),
    `client` LowCardinality(String) COMMENT 'Client named by the block graffiti, or unknown' CODEC(ZSTD(1)),
    `version` LowCardinality(String) COMMENT 'Release version the graffiti resolves to, else the version it states, empty when unresolved' CODEC(ZSTD(1)),
    `commit_prefix` LowCardinality(String) COMMENT 'Commit prefix from the graffiti, lowercase, empty when there is none' CODEC(ZSTD(1)),
    `release_status` LowCardinality(String) COMMENT 'How the version was resolved, see the table comment for values' CODEC(ZSTD(1)),
    `block_count` UInt32 COMMENT 'Number of canonical blocks with this client, version and release status' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(hour_start_date_time)
ORDER BY (hour_start_date_time, entity, layer, client, version, commit_prefix, release_status)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Hourly canonical block counts per staking entity, per consensus and execution client release resolved from block graffiti. Each block counts once per layer. release_status: commit_match (the commit is a release tag commit agreeing with any version the graffiti states), commit_untagged (a default or release branch commit between tags, version is the release it builds on, else the stated version, empty for a development build with no recent tag), commit_mismatch (the commit resolves to another release than the stated version, which some clients leave stale, version is the commit release), commit_ambiguous (the prefix matches several commits), commit_unmatched (no release or branch commit, a custom or fork build), commit_short (a 2 character commit), commit_zero (an all-zero commit), version_match or version_unmatched (a version string with no commit, matched to a release tag or not), codes_min (client codes without commits), no_commit (no version information) or none (unknown client). Rows whose commit does not resolve keep the version the graffiti states. Rows with neither have an empty version';

CREATE TABLE fct_block_graffiti_client_version_by_entity_hourly ON CLUSTER '{cluster}' AS fct_block_graffiti_client_version_by_entity_hourly_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_graffiti_client_version_by_entity_hourly_local,
    cityHash64(hour_start_date_time, entity, layer, client, version, commit_prefix, release_status)
)
COMMENT 'Hourly canonical block counts per staking entity, per consensus and execution client release resolved from block graffiti. Each block counts once per layer. release_status: commit_match (the commit is a release tag commit agreeing with any version the graffiti states), commit_untagged (a default or release branch commit between tags, version is the release it builds on, else the stated version, empty for a development build with no recent tag), commit_mismatch (the commit resolves to another release than the stated version, which some clients leave stale, version is the commit release), commit_ambiguous (the prefix matches several commits), commit_unmatched (no release or branch commit, a custom or fork build), commit_short (a 2 character commit), commit_zero (an all-zero commit), version_match or version_unmatched (a version string with no commit, matched to a release tag or not), codes_min (client codes without commits), no_commit (no version information) or none (unknown client). Rows whose commit does not resolve keep the version the graffiti states. Rows with neither have an empty version';

CREATE TABLE fct_block_graffiti_client_version_by_entity_weekly_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `week_start_date` Date COMMENT 'Start of the week period (Monday, UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `entity` LowCardinality(String) COMMENT 'Staking entity of the proposer from dim_node, empty when the validator has none' CODEC(ZSTD(1)),
    `layer` LowCardinality(String) COMMENT 'Client layer: consensus or execution' CODEC(ZSTD(1)),
    `client` LowCardinality(String) COMMENT 'Client named by the block graffiti, or unknown' CODEC(ZSTD(1)),
    `version` LowCardinality(String) COMMENT 'Release version the graffiti resolves to, else the version it states, empty when unresolved' CODEC(ZSTD(1)),
    `commit_prefix` LowCardinality(String) COMMENT 'Commit prefix from the graffiti, lowercase, empty when there is none' CODEC(ZSTD(1)),
    `release_status` LowCardinality(String) COMMENT 'How the version was resolved, see the table comment for values' CODEC(ZSTD(1)),
    `block_count` UInt32 COMMENT 'Number of canonical blocks with this client, version and release status' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfYear(week_start_date)
ORDER BY (week_start_date, entity, layer, client, version, commit_prefix, release_status)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Weekly (Monday to Sunday, UTC) canonical block counts per staking entity, per consensus and execution client release resolved from block graffiti. Each block counts once per layer. release_status: commit_match (the commit is a release tag commit agreeing with any version the graffiti states), commit_untagged (a default or release branch commit between tags, version is the release it builds on, else the stated version, empty for a development build with no recent tag), commit_mismatch (the commit resolves to another release than the stated version, which some clients leave stale, version is the commit release), commit_ambiguous (the prefix matches several commits), commit_unmatched (no release or branch commit, a custom or fork build), commit_short (a 2 character commit), commit_zero (an all-zero commit), version_match or version_unmatched (a version string with no commit, matched to a release tag or not), codes_min (client codes without commits), no_commit (no version information) or none (unknown client). Rows whose commit does not resolve keep the version the graffiti states. Rows with neither have an empty version';

CREATE TABLE fct_block_graffiti_client_version_by_entity_weekly ON CLUSTER '{cluster}' AS fct_block_graffiti_client_version_by_entity_weekly_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_graffiti_client_version_by_entity_weekly_local,
    cityHash64(week_start_date, entity, layer, client, version, commit_prefix, release_status)
)
COMMENT 'Weekly (Monday to Sunday, UTC) canonical block counts per staking entity, per consensus and execution client release resolved from block graffiti. Each block counts once per layer. release_status: commit_match (the commit is a release tag commit agreeing with any version the graffiti states), commit_untagged (a default or release branch commit between tags, version is the release it builds on, else the stated version, empty for a development build with no recent tag), commit_mismatch (the commit resolves to another release than the stated version, which some clients leave stale, version is the commit release), commit_ambiguous (the prefix matches several commits), commit_unmatched (no release or branch commit, a custom or fork build), commit_short (a 2 character commit), commit_zero (an all-zero commit), version_match or version_unmatched (a version string with no commit, matched to a release tag or not), codes_min (client codes without commits), no_commit (no version information) or none (unknown client). Rows whose commit does not resolve keep the version the graffiti states. Rows with neither have an empty version';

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

ALTER TABLE admin_cbt_incremental_local ON CLUSTER '{cluster}'
DELETE WHERE `table` IN (
    'fct_block_proposer_entity',
    'fct_block_graffiti',
    'int_block_graffiti_release',
    'fct_block_proposer_by_entity',
    'fct_attestation_liveness_by_entity',
    'fct_attestation_liveness_by_entity_head',
    'fct_attestation_vote_correctness_by_entity_hourly',
    'fct_attestation_vote_correctness_by_entity_daily',
    'fct_validator_consolidation_by_entity_daily',
    'fct_validator_stake_by_entity_daily',
    'fct_validator_performance_by_entity_rolling',
    'fct_block_proposal_by_entity_daily',
    'fct_block_graffiti_client_by_entity_daily',
    'fct_block_graffiti_client_by_entity_hourly',
    'fct_block_graffiti_client_version_by_entity_daily',
    'fct_block_graffiti_client_version_by_entity_hourly',
    'fct_block_graffiti_client_version_by_entity_weekly',
    'fct_validator_stake_by_entity_group_daily',
    'fct_attestation_vote_correctness_by_entity_group_daily',
    'fct_block_proposal_by_entity_group_daily',
    'fct_block_graffiti_client_by_entity_group_daily',
    'fct_block_graffiti_client_version_by_entity_group_daily',
    'fct_block_graffiti_client_by_entity_weekly',
    'fct_validator_stake_by_label_daily'
) SETTINGS mutations_sync = 2;
