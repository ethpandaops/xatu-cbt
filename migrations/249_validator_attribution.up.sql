-- Replaces the single validator entity label with roles: organisation, allocator, operator organisation and operator
-- (plus principal and custodian on dim_validator_attribution), attributed as of each epoch. Every table keyed by
-- entity is recreated keyed by organisation and operator organisation, with entity kept as an alias of organisation
-- for readers of the old column, and its coverage is reset so CBT rebuilds it from its first position. On the
-- Stakalytics network (mainnet) the recreated models fail until dim_validator_attribution has run, and
-- dim_validator_attribution fails until Stakalytics has loaded.

CREATE TABLE int_validator_attribution_stakalytics_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `validator_index` UInt32 COMMENT 'The index of the validator' CODEC(ZSTD(1)),
    `from_epoch` UInt32 COMMENT 'First epoch of the interval the validator kept this attribution' CODEC(ZSTD(1)),
    `to_epoch` Nullable(UInt32) COMMENT 'Epoch the interval ended, NULL while it is open' CODEC(ZSTD(1)),
    `organisation` LowCardinality(String) COMMENT 'Organisation behind the allocator, a Stakalytics entity id such as coinbase or lido, empty when unattributed',
    `allocator` LowCardinality(String) COMMENT 'Staking product or protocol module that chose the operator, such as coinbase/prime or lido/1, empty when unattributed',
    `allocator_basis` LowCardinality(String) COMMENT 'How the allocator is known: derived (read from protocol contracts), asserted (a recorded decision) or inferred (a heuristic)',
    `allocator_method` LowCardinality(String) COMMENT 'Stakalytics method behind the allocator, such as lido.signing_key or decision.attribute',
    `operator` String COMMENT 'Who runs the keys, such as a Lido node operator lido/1/10. Set on the interval holding snapshot_epoch, and on earlier intervals when every current validator of the box shares it or the validator kept its allocator, empty otherwise' CODEC(ZSTD(1)),
    `operator_organisation` LowCardinality(String) COMMENT 'Organisation running the operator, set as operator is',
    `operator_basis` LowCardinality(String) COMMENT 'How the operator is known: derived, asserted or inferred',
    `operator_method` LowCardinality(String) COMMENT 'Stakalytics method behind the operator',
    `operator_owner` LowCardinality(String) COMMENT 'Ultimate owner of the operator organisation, where a Stakalytics decision records one',
    `principal` LowCardinality(String) COMMENT 'Whose ETH it is, where that differs from the allocator and a Stakalytics decision establishes it, on the interval holding snapshot_epoch only',
    `custodian` LowCardinality(String) COMMENT 'Who holds the withdrawal address for another, where a Stakalytics decision establishes it, on the interval holding snapshot_epoch only',
    `snapshot_epoch` UInt32 COMMENT 'Last epoch the loaded Stakalytics dataset covers' CODEC(ZSTD(1)),
    `load_rows` UInt32 COMMENT 'Rows in the load this row came from, so a reader can tell a load every shard has fully received' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) ORDER BY (`validator_index`, `from_epoch`, `updated_date_time`)
COMMENT 'Validator attributions from Stakalytics (pintail.xyz/staking, CC BY 4.0): one row per validator per interval it kept one attribution, per load. Loads stay separate until the loader removes earlier ones. Mainnet only';

CREATE TABLE int_validator_attribution_stakalytics ON CLUSTER '{cluster}' AS int_validator_attribution_stakalytics_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_validator_attribution_stakalytics_local,
    cityHash64(`validator_index`)
);

CREATE TABLE dim_stakalytics_entity_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `entity` String COMMENT 'Stakalytics entity id, such as coinbase/prime, stable across releases' CODEC(ZSTD(1)),
    `name` String COMMENT 'Display name' CODEC(ZSTD(1)),
    `kind` LowCardinality(String) COMMENT 'Kind of entity, such as exchange, node_operator or liquid_staking_protocol',
    `parent` String COMMENT 'Parent entity id, empty for an organisation' CODEC(ZSTD(1)),
    `organisation` String COMMENT 'Top of the entity chain of parents' CODEC(ZSTD(1)),
    `owner` String COMMENT 'Ultimate owner of an operator organisation, where a Stakalytics decision records one' CODEC(ZSTD(1)),
    `url` String COMMENT 'Website' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) ORDER BY (`entity`)
COMMENT 'Entities named by Stakalytics (pintail.xyz/staking, CC BY 4.0). Mainnet only';

CREATE TABLE dim_stakalytics_entity ON CLUSTER '{cluster}' AS dim_stakalytics_entity_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    dim_stakalytics_entity_local,
    cityHash64(`entity`)
);

CREATE TABLE dim_entity_address_seed_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `withdrawal_address` String COMMENT 'Withdrawal address, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `organisation` String COMMENT 'Organisation the address maps to' CODEC(ZSTD(1)),
    `operator_organisation` String COMMENT 'Operator organisation the address maps to, empty when the labels did not say' CODEC(ZSTD(1)),
    `migalabs_name` String COMMENT 'The retired MigaLabs label the address was seeded from' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) ORDER BY (`withdrawal_address`)
COMMENT 'Withdrawal addresses whose validators Stakalytics leaves unattributed and the retired MigaLabs labels named one way (at least 90% of their stake), mapped once to organisations through dim_entity_alias';

CREATE TABLE dim_entity_address_seed ON CLUSTER '{cluster}' AS dim_entity_address_seed_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    dim_entity_address_seed_local,
    cityHash64(`withdrawal_address`)
);

CREATE TABLE dim_entity_alias_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `name` String COMMENT 'A retired MigaLabs entity label' CODEC(ZSTD(1)),
    `organisation` String COMMENT 'Organisation the label maps to: a Stakalytics entity id, or our own id where Stakalytics names none' CODEC(ZSTD(1)),
    `operator_organisation` String COMMENT 'Operator organisation the label maps to, empty when it does not name one' CODEC(ZSTD(1)),
    `method` LowCardinality(String) COMMENT 'How the label was mapped: stakalytics_majority (at least 90% of its stake), stakalytics_name (same name), lido_operator (a Lido node operator label), hand, own, whale_majority (an old whale_<prefix> name whose stake Stakalytics mostly attributes to one organisation) or whale_address (the whale cluster of its largest unattributed withdrawal address)'
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) ORDER BY (`name`)
COMMENT 'Crosswalk from the retired MigaLabs entity labels to organisations';

CREATE TABLE dim_entity_alias ON CLUSTER '{cluster}' AS dim_entity_alias_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    dim_entity_alias_local,
    cityHash64(`name`)
);

CREATE TABLE dim_validator_attribution_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `validator_index` UInt32 COMMENT 'The index of the validator' CODEC(ZSTD(1)),
    `from_epoch` UInt32 COMMENT 'First epoch this attribution applies to. A validator''s first row starts at 0, so it also covers the validator before activation' CODEC(ZSTD(1)),
    `to_epoch` Nullable(UInt32) COMMENT 'from_epoch of the validator''s next row, NULL on its current row' CODEC(ZSTD(1)),
    `organisation` LowCardinality(String) COMMENT 'Organisation whose staking product holds the stake, such as lido, coinbase or whale_<withdrawal address>, empty when unattributed',
    `allocator` LowCardinality(String) COMMENT 'Staking product or protocol module that chose the operator, such as coinbase/prime, lido/1 or rocket-pool/reth, empty when unknown',
    `operator` String COMMENT 'The single operator running the keys, such as the Lido node operator lido/1/10 or rocket-pool/node/<address>, empty when unknown' CODEC(ZSTD(1)),
    `operator_organisation` LowCardinality(String) COMMENT 'Organisation behind the operator, such as figment for lido/1/10, empty when unknown. Lido CSM operators and Rocket Pool nodes usually have none',
    `principal` LowCardinality(String) COMMENT 'Whose ETH it is, where Stakalytics establishes that it differs from the allocator, empty otherwise. Current rows only',
    `custodian` LowCardinality(String) COMMENT 'Who holds the withdrawal address for another, where Stakalytics establishes it, empty otherwise. Current rows only',
    `organisation_source` LowCardinality(String) COMMENT 'Source of the organisation: stakalytics, rocketpool, cartographoor, dora, address_seed, address_match or whale_cluster',
    `organisation_basis` LowCardinality(String) COMMENT 'How the organisation is known: derived, asserted or inferred (Stakalytics and our own matching), or legacy (the address seed)',
    `operator_source` LowCardinality(String) COMMENT 'Source of the operator, or of the operator organisation where there is no operator, as organisation_source. Where the Rocket Pool registry names the node, the operator organisation can still come from Stakalytics',
    `operator_basis` LowCardinality(String) COMMENT 'How the operator is known, as organisation_basis'
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) ORDER BY (`validator_index`, `from_epoch`)
COMMENT 'Who stands behind each validator as of each epoch: Stakalytics (pintail.xyz/staking, CC BY 4.0), then the Rocket Pool registry, our own validator ranges and names, the address seed, address matching and whale clusters';

CREATE TABLE dim_validator_attribution ON CLUSTER '{cluster}' AS dim_validator_attribution_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    dim_validator_attribution_local,
    cityHash64(`validator_index`)
);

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
    `organisation` Nullable(String) COMMENT 'Organisation whose staking product holds the stake, from dim_validator_attribution as of the epoch, NULL when not attributed' CODEC(ZSTD(1)),
    `allocator` Nullable(String) COMMENT 'Staking product or protocol module that chose the operator, such as coinbase/prime or lido/1, from dim_validator_attribution as of the epoch, NULL when not attributed' CODEC(ZSTD(1)),
    `operator_organisation` Nullable(String) COMMENT 'Organisation that runs the validator keys, from dim_validator_attribution as of the epoch, NULL when not attributed' CODEC(ZSTD(1)),
    `operator` Nullable(String) COMMENT 'The specific operator, such as a Lido node operator or rocket-pool/node/<address>, from dim_validator_attribution as of the epoch, NULL when not attributed' CODEC(ZSTD(1)),
    `entity` Nullable(String) ALIAS organisation COMMENT 'The organisation, under the column name readers used before the attribution roles',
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
COMMENT 'Block proposer organisation, allocator, operator organisation and operator for the unfinalized chain. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';
CREATE TABLE fct_block_proposer_entity ON CLUSTER '{cluster}' AS fct_block_proposer_entity_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_proposer_entity_local,
    cityHash64(slot_start_date_time)
)
COMMENT 'Block proposer organisation, allocator, operator organisation and operator for the unfinalized chain. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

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
    `organisation` LowCardinality(String) COMMENT 'Organisation whose staking product holds the stake, from dim_validator_attribution as of the epoch, empty when not attributed',
    `allocator` LowCardinality(String) COMMENT 'Staking product or protocol module that chose the operator, such as coinbase/prime or lido/1, from dim_validator_attribution as of the epoch, empty when not attributed',
    `operator_organisation` LowCardinality(String) COMMENT 'Organisation that runs the validator keys, from dim_validator_attribution as of the epoch, empty when not attributed',
    `operator` String COMMENT 'The specific operator, such as a Lido node operator or rocket-pool/node/<address>, from dim_validator_attribution as of the epoch, empty when not attributed' CODEC(ZSTD(1)),
    `entity` LowCardinality(String) ALIAS organisation COMMENT 'The organisation, under the column name readers used before the attribution roles',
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
COMMENT 'Canonical beacon block graffiti with the consensus and execution clients it names, parsed from the engine API client version codes or client default graffiti. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';
CREATE TABLE fct_block_graffiti ON CLUSTER '{cluster}' AS fct_block_graffiti_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_graffiti_local,
    cityHash64(slot_start_date_time, block_root)
)
COMMENT 'Canonical beacon block graffiti with the consensus and execution clients it names, parsed from the engine API client version codes or client default graffiti. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE int_block_graffiti_release_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `slot` UInt32 COMMENT 'The slot number of the block' CODEC(DoubleDelta, ZSTD(1)),
    `slot_start_date_time` DateTime COMMENT 'The wall clock time when the slot started' CODEC(DoubleDelta, ZSTD(1)),
    `epoch` UInt32 COMMENT 'The epoch number containing the slot' CODEC(DoubleDelta, ZSTD(1)),
    `epoch_start_date_time` DateTime COMMENT 'The wall clock time when the epoch started' CODEC(DoubleDelta, ZSTD(1)),
    `block_root` String COMMENT 'The root of the canonical beacon block' CODEC(ZSTD(1)),
    `proposer_index` UInt32 COMMENT 'The validator index of the block proposer' CODEC(ZSTD(1)),
    `organisation` LowCardinality(String) COMMENT 'Organisation whose staking product holds the stake, from dim_validator_attribution as of the epoch, empty when not attributed',
    `allocator` LowCardinality(String) COMMENT 'Staking product or protocol module that chose the operator, such as coinbase/prime or lido/1, from dim_validator_attribution as of the epoch, empty when not attributed',
    `operator_organisation` LowCardinality(String) COMMENT 'Organisation that runs the validator keys, from dim_validator_attribution as of the epoch, empty when not attributed',
    `operator` String COMMENT 'The specific operator, such as a Lido node operator or rocket-pool/node/<address>, from dim_validator_attribution as of the epoch, empty when not attributed' CODEC(ZSTD(1)),
    `entity` LowCardinality(String) ALIAS organisation COMMENT 'The organisation, under the column name readers used before the attribution roles',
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
COMMENT 'Canonical blocks with the client releases their graffiti resolves to, resolved like the Lab slot page. release_status: commit_match (the commit is a release tag commit agreeing with any version the graffiti states), commit_untagged (a default or release branch commit between tags, version is the release it builds on, else the stated version, empty for a development build with no recent tag), commit_mismatch (the commit resolves to another release than the stated version, which some clients leave stale, version is the commit release), commit_ambiguous (the prefix matches several commits), commit_unmatched (no release or branch commit, a custom or fork build), commit_short (a 2 character commit), commit_zero (an all-zero commit), version_match or version_unmatched (a version string with no commit, matched to a release tag or not), codes_min (client codes without commits), no_commit (no version information) or none (unknown client). Rows whose commit does not resolve keep the version the graffiti states. Rows with neither have an empty version. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';
CREATE TABLE int_block_graffiti_release ON CLUSTER '{cluster}' AS int_block_graffiti_release_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_block_graffiti_release_local,
    cityHash64(slot_start_date_time, block_root)
)
COMMENT 'Canonical blocks with the client releases their graffiti resolves to, resolved like the Lab slot page. release_status: commit_match (the commit is a release tag commit agreeing with any version the graffiti states), commit_untagged (a default or release branch commit between tags, version is the release it builds on, else the stated version, empty for a development build with no recent tag), commit_mismatch (the commit resolves to another release than the stated version, which some clients leave stale, version is the commit release), commit_ambiguous (the prefix matches several commits), commit_unmatched (no release or branch commit, a custom or fork build), commit_short (a 2 character commit), commit_zero (an all-zero commit), version_match or version_unmatched (a version string with no commit, matched to a release tag or not), codes_min (client codes without commits), no_commit (no version information) or none (unknown client). Rows whose commit does not resolve keep the version the graffiti states. Rows with neither have an empty version. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE fct_block_proposer_by_entity_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `slot` UInt32 COMMENT 'The slot number' CODEC(DoubleDelta, ZSTD(1)),
    `slot_start_date_time` DateTime COMMENT 'The wall clock time when the slot started' CODEC(DoubleDelta, ZSTD(1)),
    `epoch` UInt32 COMMENT 'The epoch number containing the slot' CODEC(DoubleDelta, ZSTD(1)),
    `epoch_start_date_time` DateTime COMMENT 'The wall clock time when the epoch started' CODEC(DoubleDelta, ZSTD(1)),
    `organisation` LowCardinality(String) COMMENT 'Organisation whose staking product holds the stake, from dim_validator_attribution as of the epoch, unknown when not attributed',
    `allocator` LowCardinality(String) COMMENT 'Staking product or protocol module that chose the operator, such as coinbase/prime or lido/1, from dim_validator_attribution as of the epoch, unknown when not attributed',
    `operator_organisation` LowCardinality(String) COMMENT 'Organisation that runs the validator keys, from dim_validator_attribution as of the epoch, unknown when not attributed',
    `operator` String COMMENT 'The specific operator, such as a Lido node operator or rocket-pool/node/<address>, from dim_validator_attribution as of the epoch, unknown when not attributed' CODEC(ZSTD(1)),
    `entity` LowCardinality(String) ALIAS organisation COMMENT 'The organisation, under the column name readers used before the attribution roles',
    `proposer_validator_index` UInt32 COMMENT 'The validator index of the scheduled proposer' CODEC(ZSTD(1)),
    `block_root` Nullable(String) COMMENT 'The beacon block root, NULL when the slot was missed' CODEC(ZSTD(1)),
    `status` LowCardinality(String) COMMENT 'canonical, orphaned (a block was seen but is not on the finalized chain) or missed (no block was seen)' CODEC(ZSTD(1)),
    PROJECTION p_by_organisation
    (
        SELECT *
        ORDER BY
            organisation,
            slot_start_date_time
    )
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(slot_start_date_time)
ORDER BY slot_start_date_time
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Every slot of the finalized chain with the organisation and operator of its scheduled proposer and how the proposal ended: canonical, orphaned or missed. Validators map to their organisation and operator organisation in dim_validator_attribution as of the epoch, and validators it does not name are unknown. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';
CREATE TABLE fct_block_proposer_by_entity ON CLUSTER '{cluster}' AS fct_block_proposer_by_entity_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_proposer_by_entity_local,
    cityHash64(slot_start_date_time)
)
COMMENT 'Every slot of the finalized chain with the organisation and operator of its scheduled proposer and how the proposal ended: canonical, orphaned or missed. Validators map to their organisation and operator organisation in dim_validator_attribution as of the epoch, and validators it does not name are unknown. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE fct_attestation_liveness_by_entity_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `slot` UInt32 COMMENT 'The slot number' CODEC(DoubleDelta, ZSTD(1)),
    `slot_start_date_time` DateTime COMMENT 'The wall clock time when the slot started' CODEC(DoubleDelta, ZSTD(1)),
    `epoch` UInt32 COMMENT 'The epoch number containing the slot' CODEC(DoubleDelta, ZSTD(1)),
    `epoch_start_date_time` DateTime COMMENT 'The wall clock time when the epoch started' CODEC(DoubleDelta, ZSTD(1)),
    `organisation` String COMMENT 'Organisation whose staking product holds the stake, from dim_validator_attribution as of the epoch, unknown when not attributed' CODEC(ZSTD(1)),
    `operator_organisation` String COMMENT 'Organisation that runs the validator keys, from dim_validator_attribution as of the epoch, unknown when not attributed' CODEC(ZSTD(1)),
    `entity` String ALIAS organisation COMMENT 'The organisation, under the column name readers used before the attribution roles',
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
ORDER BY (slot_start_date_time, organisation, operator_organisation)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Attestation liveness aggregated by organisation and operator organisation, preferring settled canonical participation over the real-time head view. One row per (slot, organisation, operator_organisation) with counts for both attested and missed attestations. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';
CREATE TABLE fct_attestation_liveness_by_entity ON CLUSTER '{cluster}' AS fct_attestation_liveness_by_entity_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_attestation_liveness_by_entity_local,
    cityHash64(slot)
)
COMMENT 'Attestation liveness aggregated by organisation and operator organisation, preferring settled canonical participation over the real-time head view. One row per (slot, organisation, operator_organisation) with counts for both attested and missed attestations. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE fct_attestation_liveness_by_entity_head_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `slot` UInt32 COMMENT 'The slot number' CODEC(DoubleDelta, ZSTD(1)),
    `slot_start_date_time` DateTime COMMENT 'The wall clock time when the slot started' CODEC(DoubleDelta, ZSTD(1)),
    `epoch` UInt32 COMMENT 'The epoch number containing the slot' CODEC(DoubleDelta, ZSTD(1)),
    `epoch_start_date_time` DateTime COMMENT 'The wall clock time when the epoch started' CODEC(DoubleDelta, ZSTD(1)),
    `organisation` String COMMENT 'Organisation whose staking product holds the stake, from dim_validator_attribution as of the epoch, unknown when not attributed' CODEC(ZSTD(1)),
    `operator_organisation` String COMMENT 'Organisation that runs the validator keys, from dim_validator_attribution as of the epoch, unknown when not attributed' CODEC(ZSTD(1)),
    `entity` String ALIAS organisation COMMENT 'The organisation, under the column name readers used before the attribution roles',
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
ORDER BY (slot_start_date_time, organisation, operator_organisation)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Attestation liveness aggregated by organisation and operator organisation for the head chain. One row per (slot, organisation, operator_organisation) with counts for both attested and missed attestations. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';
CREATE TABLE fct_attestation_liveness_by_entity_head ON CLUSTER '{cluster}' AS fct_attestation_liveness_by_entity_head_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_attestation_liveness_by_entity_head_local,
    cityHash64(slot)
)
COMMENT 'Attestation liveness aggregated by organisation and operator organisation for the head chain. One row per (slot, organisation, operator_organisation) with counts for both attested and missed attestations. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE fct_attestation_vote_correctness_by_entity_hourly_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `hour_start_date_time` DateTime COMMENT 'Start of the hour period' CODEC(DoubleDelta, ZSTD(1)),
    `organisation` LowCardinality(String) COMMENT 'Organisation whose staking product holds the stake, from dim_validator_attribution as of the epoch, unknown when not attributed',
    `operator_organisation` LowCardinality(String) COMMENT 'Organisation that runs the validator keys, from dim_validator_attribution as of the epoch, unknown when not attributed',
    `entity` LowCardinality(String) ALIAS organisation COMMENT 'The organisation, under the column name readers used before the attribution roles',
    `validator_count` UInt32 COMMENT 'Validators of the entity with attestation duties in the hour' CODEC(ZSTD(1)),
    `total_duties` UInt64 COMMENT 'Attestation duties' CODEC(ZSTD(1)),
    `attested_count` UInt64 COMMENT 'Attestations included on the finalized chain' CODEC(ZSTD(1)),
    `missed_count` UInt64 COMMENT 'Attestations missed: duties with no attestation included on the finalized chain' CODEC(ZSTD(1)),
    `head_correct_count` UInt64 COMMENT 'Head votes that were correct' CODEC(ZSTD(1)),
    `target_correct_count` UInt64 COMMENT 'Target votes that were correct' CODEC(ZSTD(1)),
    `source_correct_count` UInt64 COMMENT 'Source votes that were correct, from attestations seen on gossip' CODEC(ZSTD(1)),
    `avg_inclusion_distance` Nullable(Float64) COMMENT 'Mean inclusion distance in slots per included attestation, NULL when there were none' CODEC(ZSTD(1)),
    PROJECTION p_by_organisation
    (
        SELECT *
        ORDER BY
            organisation, operator_organisation,
            hour_start_date_time
    )
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(hour_start_date_time)
ORDER BY (hour_start_date_time, organisation, operator_organisation)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Hourly attestation liveness, vote correctness and inclusion per staking organisation and operator organisation on the finalized chain. Duties are total_duties = attested_count + missed_count. Validators map to their organisation and operator organisation in dim_validator_attribution as of the epoch, and validators it does not name are unknown, so the rows of an hour sum to the whole network. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';
CREATE TABLE fct_attestation_vote_correctness_by_entity_hourly ON CLUSTER '{cluster}' AS fct_attestation_vote_correctness_by_entity_hourly_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_attestation_vote_correctness_by_entity_hourly_local,
    cityHash64(hour_start_date_time, organisation, operator_organisation)
)
COMMENT 'Hourly attestation liveness, vote correctness and inclusion per staking organisation and operator organisation on the finalized chain. Duties are total_duties = attested_count + missed_count. Validators map to their organisation and operator organisation in dim_validator_attribution as of the epoch, and validators it does not name are unknown, so the rows of an hour sum to the whole network. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE fct_attestation_vote_correctness_by_entity_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the day period' CODEC(DoubleDelta, ZSTD(1)),
    `organisation` LowCardinality(String) COMMENT 'Organisation whose staking product holds the stake, from dim_validator_attribution as of the epoch, unknown when not attributed',
    `operator_organisation` LowCardinality(String) COMMENT 'Organisation that runs the validator keys, from dim_validator_attribution as of the epoch, unknown when not attributed',
    `entity` LowCardinality(String) ALIAS organisation COMMENT 'The organisation, under the column name readers used before the attribution roles',
    `validator_count` UInt32 COMMENT 'Most validators of the entity with attestation duties in one hour of the day' CODEC(ZSTD(1)),
    `total_duties` UInt64 COMMENT 'Attestation duties' CODEC(ZSTD(1)),
    `attested_count` UInt64 COMMENT 'Attestations included on the finalized chain' CODEC(ZSTD(1)),
    `missed_count` UInt64 COMMENT 'Attestations missed: duties with no attestation included on the finalized chain' CODEC(ZSTD(1)),
    `head_correct_count` UInt64 COMMENT 'Head votes that were correct' CODEC(ZSTD(1)),
    `target_correct_count` UInt64 COMMENT 'Target votes that were correct' CODEC(ZSTD(1)),
    `source_correct_count` UInt64 COMMENT 'Source votes that were correct, from attestations seen on gossip' CODEC(ZSTD(1)),
    `avg_inclusion_distance` Nullable(Float64) COMMENT 'Mean inclusion distance in slots per included attestation, NULL when there were none' CODEC(ZSTD(1)),
    PROJECTION p_by_organisation
    (
        SELECT *
        ORDER BY
            organisation, operator_organisation,
            day_start_date
    )
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(day_start_date)
ORDER BY (day_start_date, organisation, operator_organisation)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Daily attestation liveness, vote correctness and inclusion per staking organisation and operator organisation on the finalized chain. Duties are total_duties = attested_count + missed_count. Validators map to their organisation and operator organisation in dim_validator_attribution as of the epoch, and validators it does not name are unknown, so the rows of a day sum to the whole network. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';
CREATE TABLE fct_attestation_vote_correctness_by_entity_daily ON CLUSTER '{cluster}' AS fct_attestation_vote_correctness_by_entity_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_attestation_vote_correctness_by_entity_daily_local,
    cityHash64(day_start_date, organisation, operator_organisation)
)
COMMENT 'Daily attestation liveness, vote correctness and inclusion per staking organisation and operator organisation on the finalized chain. Duties are total_duties = attested_count + missed_count. Validators map to their organisation and operator organisation in dim_validator_attribution as of the epoch, and validators it does not name are unknown, so the rows of a day sum to the whole network. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE fct_validator_consolidation_by_entity_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `organisation` String COMMENT 'Organisation whose staking product holds the stake, from dim_validator_attribution as of the epoch, unknown when not attributed' CODEC(ZSTD(1)),
    `operator_organisation` String COMMENT 'Organisation that runs the validator keys, from dim_validator_attribution as of the epoch, unknown when not attributed' CODEC(ZSTD(1)),
    `entity` String ALIAS organisation COMMENT 'The organisation, under the column name readers used before the attribution roles',
    `consolidated_count` UInt32 COMMENT 'Consolidations the queue processed during the day whose source had 0x01 credentials' CODEC(ZSTD(1)),
    `consolidated_effective_balance` UInt64 COMMENT 'Effective balance those sources moved onto 0x02 targets, in Gwei, excluding slashed sources' CODEC(ZSTD(1)),
    `merged_count` UInt32 COMMENT 'Consolidations the queue processed during the day whose source already had 0x02 credentials' CODEC(ZSTD(1)),
    `merged_effective_balance` UInt64 COMMENT 'Effective balance those sources merged into other 0x02 validators, in Gwei, excluding slashed sources' CODEC(ZSTD(1)),
    `switched_count` UInt32 COMMENT 'Validators that switched to 0x02 credentials in a block of the day' CODEC(ZSTD(1)),
    `switched_effective_balance` UInt64 COMMENT 'Effective balance of those validators in the epoch they switched, in Gwei' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, organisation, operator_organisation)
COMMENT 'Stake each organisation moved onto 0x02 credentials each day, by the organisation and operator organisation of the validator it left: consolidations from 0x01 sources, merges of 0x02 sources, and switches. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';
CREATE TABLE fct_validator_consolidation_by_entity_daily ON CLUSTER '{cluster}' AS fct_validator_consolidation_by_entity_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_validator_consolidation_by_entity_daily_local,
    cityHash64(day_start_date, organisation, operator_organisation)
)
COMMENT 'Stake each organisation moved onto 0x02 credentials each day, by the organisation and operator organisation of the validator it left: consolidations from 0x01 sources, merges of 0x02 sources, and switches. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE fct_validator_stake_by_entity_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `epoch` UInt32 COMMENT 'Epoch of the snapshot: the last epoch of the day, or the latest epoch for today' CODEC(DoubleDelta, ZSTD(1)),
    `epoch_start_date_time` DateTime COMMENT 'Wall clock time when the snapshot epoch started' CODEC(DoubleDelta, ZSTD(1)),
    `organisation` String COMMENT 'Organisation whose staking product holds the stake, from dim_validator_attribution as of the epoch, unknown when not attributed' CODEC(ZSTD(1)),
    `operator_organisation` String COMMENT 'Organisation that runs the validator keys, from dim_validator_attribution as of the epoch, unknown when not attributed' CODEC(ZSTD(1)),
    `entity` String ALIAS organisation COMMENT 'The organisation, under the column name readers used before the attribution roles',
    `credential_type` LowCardinality(String) COMMENT 'Withdrawal credential prefix at the snapshot: 0x00, 0x01 or 0x02',
    `active_validator_count` UInt32 COMMENT 'Active validators (active_ongoing, active_exiting, active_slashed)' CODEC(ZSTD(1)),
    `active_effective_balance` UInt64 COMMENT 'Sum of active validators\' effective balance in Gwei (active stake)' CODEC(ZSTD(1)),
    `active_balance` UInt64 COMMENT 'Sum of active validators\' balance in Gwei' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', epoch)
PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, organisation, operator_organisation, credential_type)
COMMENT 'Active validators and stake by organisation and operator organisation and withdrawal credential type, one snapshot per day. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';
CREATE TABLE fct_validator_stake_by_entity_daily ON CLUSTER '{cluster}' AS fct_validator_stake_by_entity_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_validator_stake_by_entity_daily_local,
    cityHash64(day_start_date)
)
COMMENT 'Active validators and stake by organisation and operator organisation and withdrawal credential type, one snapshot per day. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE fct_validator_performance_by_entity_rolling_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `period` LowCardinality(String) COMMENT 'Rolling period: 24h (the last 24 complete hours), 7d, 30d, 90d or 1y (the last complete UTC days), or all (every day with data)' CODEC(ZSTD(1)),
    `organisation` LowCardinality(String) COMMENT 'Organisation whose staking product holds the stake, from dim_validator_attribution as of the epoch, unknown when not attributed',
    `operator_organisation` LowCardinality(String) COMMENT 'Organisation that runs the validator keys, from dim_validator_attribution as of the epoch, unknown when not attributed',
    `entity` LowCardinality(String) ALIAS organisation COMMENT 'The organisation, under the column name readers used before the attribution roles',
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
ORDER BY (period, organisation, operator_organisation)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Attestation and block proposal performance per staking organisation and operator organisation over rolling periods, refreshed every 30 minutes: one row per period, organisation and operator organisation with duties or proposals in it. 24h sums fct_attestation_vote_correctness_by_entity_hourly and fct_block_proposer_by_entity over the last 24 complete hours. The day periods sum fct_attestation_vote_correctness_by_entity_daily and fct_block_proposal_by_entity_daily over the last complete UTC days. The rows of a period sum to the whole network. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';
CREATE TABLE fct_validator_performance_by_entity_rolling ON CLUSTER '{cluster}' AS fct_validator_performance_by_entity_rolling_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_validator_performance_by_entity_rolling_local,
    cityHash64(period, organisation, operator_organisation)
)
COMMENT 'Attestation and block proposal performance per staking organisation and operator organisation over rolling periods, refreshed every 30 minutes: one row per period, organisation and operator organisation with duties or proposals in it. 24h sums fct_attestation_vote_correctness_by_entity_hourly and fct_block_proposer_by_entity over the last 24 complete hours. The day periods sum fct_attestation_vote_correctness_by_entity_daily and fct_block_proposal_by_entity_daily over the last complete UTC days. The rows of a period sum to the whole network. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE fct_block_proposal_by_entity_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the day period' CODEC(DoubleDelta, ZSTD(1)),
    `organisation` LowCardinality(String) COMMENT 'Organisation whose staking product holds the stake, from dim_validator_attribution as of the epoch, unknown when not attributed',
    `operator_organisation` LowCardinality(String) COMMENT 'Organisation that runs the validator keys, from dim_validator_attribution as of the epoch, unknown when not attributed',
    `entity` LowCardinality(String) ALIAS organisation COMMENT 'The organisation, under the column name readers used before the attribution roles',
    `block_count` UInt32 COMMENT 'Canonical blocks proposed' CODEC(ZSTD(1)),
    `mev_block_count` UInt32 COMMENT 'Canonical blocks an external builder built: delivered by an MEV-Boost relay before Gloas, won with a builder bid from Gloas on (ePBS). The rest were built by the proposer, or before Gloas by no known relay' CODEC(ZSTD(1)),
    `avg_mev_value_eth` Nullable(Float64) COMMENT 'Mean value of the externally built blocks in ETH: the relay-reported value before Gloas, the winning bid plus its trusted execution payment from Gloas on. NULL when there were none' CODEC(ZSTD(1)),
    `orphaned_block_count` UInt32 COMMENT 'Blocks proposed that did not make the finalized chain' CODEC(ZSTD(1)),
    `missed_slot_count` UInt32 COMMENT 'Slots the entity was scheduled to propose where no block was seen' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(day_start_date)
ORDER BY (day_start_date, organisation, operator_organisation)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Daily block proposals per staking organisation and operator organisation on the finalized chain: canonical blocks, MEV share and value, orphaned blocks and missed slots. Proposals due are block_count + orphaned_block_count + missed_slot_count. Validators map to their organisation and operator organisation in dim_validator_attribution as of the epoch, and validators it does not name are unknown, so the rows of a day sum to the whole network. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';
CREATE TABLE fct_block_proposal_by_entity_daily ON CLUSTER '{cluster}' AS fct_block_proposal_by_entity_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_proposal_by_entity_daily_local,
    cityHash64(day_start_date, organisation, operator_organisation)
)
COMMENT 'Daily block proposals per staking organisation and operator organisation on the finalized chain: canonical blocks, MEV share and value, orphaned blocks and missed slots. Proposals due are block_count + orphaned_block_count + missed_slot_count. Validators map to their organisation and operator organisation in dim_validator_attribution as of the epoch, and validators it does not name are unknown, so the rows of a day sum to the whole network. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE fct_block_graffiti_client_by_entity_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the day period' CODEC(DoubleDelta, ZSTD(1)),
    `organisation` LowCardinality(String) COMMENT 'Organisation whose staking product holds the stake, from dim_validator_attribution as of the epoch, unknown when not attributed',
    `operator_organisation` LowCardinality(String) COMMENT 'Organisation that runs the validator keys, from dim_validator_attribution as of the epoch, unknown when not attributed',
    `entity` LowCardinality(String) ALIAS organisation COMMENT 'The organisation, under the column name readers used before the attribution roles',
    `consensus_client` LowCardinality(String) COMMENT 'Consensus client named by the block graffiti, or unknown' CODEC(ZSTD(1)),
    `execution_client` LowCardinality(String) COMMENT 'Execution client named by the block graffiti, or unknown' CODEC(ZSTD(1)),
    `block_count` UInt32 COMMENT 'Number of canonical blocks in the day from this entity with this consensus and execution client pair' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(day_start_date)
ORDER BY (day_start_date, organisation, operator_organisation, consensus_client, execution_client)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Daily canonical block counts per proposer organisation and operator organisation and consensus and execution client pair named by block graffiti. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';
CREATE TABLE fct_block_graffiti_client_by_entity_daily ON CLUSTER '{cluster}' AS fct_block_graffiti_client_by_entity_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_graffiti_client_by_entity_daily_local,
    cityHash64(day_start_date, organisation, operator_organisation, consensus_client, execution_client)
)
COMMENT 'Daily canonical block counts per proposer organisation and operator organisation and consensus and execution client pair named by block graffiti. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE fct_block_graffiti_client_by_entity_hourly_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `hour_start_date_time` DateTime COMMENT 'The wall clock time at the start of the hour' CODEC(DoubleDelta, ZSTD(1)),
    `organisation` LowCardinality(String) COMMENT 'Organisation whose staking product holds the stake, from dim_validator_attribution as of the epoch, unknown when not attributed',
    `operator_organisation` LowCardinality(String) COMMENT 'Organisation that runs the validator keys, from dim_validator_attribution as of the epoch, unknown when not attributed',
    `entity` LowCardinality(String) ALIAS organisation COMMENT 'The organisation, under the column name readers used before the attribution roles',
    `consensus_client` LowCardinality(String) COMMENT 'Consensus client named by the block graffiti, or unknown' CODEC(ZSTD(1)),
    `execution_client` LowCardinality(String) COMMENT 'Execution client named by the block graffiti, or unknown' CODEC(ZSTD(1)),
    `block_count` UInt32 COMMENT 'Number of canonical blocks in the hour from this entity with this consensus and execution client pair' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(hour_start_date_time)
ORDER BY (hour_start_date_time, organisation, operator_organisation, consensus_client, execution_client)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Hourly canonical block counts per proposer organisation and operator organisation and consensus and execution client pair named by block graffiti. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';
CREATE TABLE fct_block_graffiti_client_by_entity_hourly ON CLUSTER '{cluster}' AS fct_block_graffiti_client_by_entity_hourly_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_graffiti_client_by_entity_hourly_local,
    cityHash64(hour_start_date_time, organisation, operator_organisation, consensus_client, execution_client)
)
COMMENT 'Hourly canonical block counts per proposer organisation and operator organisation and consensus and execution client pair named by block graffiti. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE fct_block_graffiti_client_version_by_entity_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the day period' CODEC(DoubleDelta, ZSTD(1)),
    `organisation` LowCardinality(String) COMMENT 'Organisation whose staking product holds the stake, from dim_validator_attribution as of the epoch, unknown when not attributed',
    `operator_organisation` LowCardinality(String) COMMENT 'Organisation that runs the validator keys, from dim_validator_attribution as of the epoch, unknown when not attributed',
    `entity` LowCardinality(String) ALIAS organisation COMMENT 'The organisation, under the column name readers used before the attribution roles',
    `layer` LowCardinality(String) COMMENT 'Client layer: consensus or execution' CODEC(ZSTD(1)),
    `client` LowCardinality(String) COMMENT 'Client named by the block graffiti, or unknown' CODEC(ZSTD(1)),
    `version` LowCardinality(String) COMMENT 'Release version the graffiti resolves to, else the version it states, empty when unresolved' CODEC(ZSTD(1)),
    `commit_prefix` LowCardinality(String) COMMENT 'Commit prefix from the graffiti, lowercase, empty when there is none' CODEC(ZSTD(1)),
    `release_status` LowCardinality(String) COMMENT 'How the version was resolved, see the table comment for values' CODEC(ZSTD(1)),
    `block_count` UInt32 COMMENT 'Number of canonical blocks with this client, version and release status' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(day_start_date)
ORDER BY (day_start_date, organisation, operator_organisation, layer, client, version, commit_prefix, release_status)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Daily canonical block counts per staking organisation and operator organisation, per consensus and execution client release resolved from block graffiti. Each block counts once per layer. release_status: commit_match (the commit is a release tag commit agreeing with any version the graffiti states), commit_untagged (a default or release branch commit between tags, version is the release it builds on, else the stated version, empty for a development build with no recent tag), commit_mismatch (the commit resolves to another release than the stated version, which some clients leave stale, version is the commit release), commit_ambiguous (the prefix matches several commits), commit_unmatched (no release or branch commit, a custom or fork build), commit_short (a 2 character commit), commit_zero (an all-zero commit), version_match or version_unmatched (a version string with no commit, matched to a release tag or not), codes_min (client codes without commits), no_commit (no version information) or none (unknown client). Rows whose commit does not resolve keep the version the graffiti states. Rows with neither have an empty version. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';
CREATE TABLE fct_block_graffiti_client_version_by_entity_daily ON CLUSTER '{cluster}' AS fct_block_graffiti_client_version_by_entity_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_graffiti_client_version_by_entity_daily_local,
    cityHash64(day_start_date, organisation, operator_organisation, layer, client, version, commit_prefix, release_status)
)
COMMENT 'Daily canonical block counts per staking organisation and operator organisation, per consensus and execution client release resolved from block graffiti. Each block counts once per layer. release_status: commit_match (the commit is a release tag commit agreeing with any version the graffiti states), commit_untagged (a default or release branch commit between tags, version is the release it builds on, else the stated version, empty for a development build with no recent tag), commit_mismatch (the commit resolves to another release than the stated version, which some clients leave stale, version is the commit release), commit_ambiguous (the prefix matches several commits), commit_unmatched (no release or branch commit, a custom or fork build), commit_short (a 2 character commit), commit_zero (an all-zero commit), version_match or version_unmatched (a version string with no commit, matched to a release tag or not), codes_min (client codes without commits), no_commit (no version information) or none (unknown client). Rows whose commit does not resolve keep the version the graffiti states. Rows with neither have an empty version. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE fct_block_graffiti_client_version_by_entity_hourly_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `hour_start_date_time` DateTime COMMENT 'Start of the hour period' CODEC(DoubleDelta, ZSTD(1)),
    `organisation` LowCardinality(String) COMMENT 'Organisation whose staking product holds the stake, from dim_validator_attribution as of the epoch, unknown when not attributed',
    `operator_organisation` LowCardinality(String) COMMENT 'Organisation that runs the validator keys, from dim_validator_attribution as of the epoch, unknown when not attributed',
    `entity` LowCardinality(String) ALIAS organisation COMMENT 'The organisation, under the column name readers used before the attribution roles',
    `layer` LowCardinality(String) COMMENT 'Client layer: consensus or execution' CODEC(ZSTD(1)),
    `client` LowCardinality(String) COMMENT 'Client named by the block graffiti, or unknown' CODEC(ZSTD(1)),
    `version` LowCardinality(String) COMMENT 'Release version the graffiti resolves to, else the version it states, empty when unresolved' CODEC(ZSTD(1)),
    `commit_prefix` LowCardinality(String) COMMENT 'Commit prefix from the graffiti, lowercase, empty when there is none' CODEC(ZSTD(1)),
    `release_status` LowCardinality(String) COMMENT 'How the version was resolved, see the table comment for values' CODEC(ZSTD(1)),
    `block_count` UInt32 COMMENT 'Number of canonical blocks with this client, version and release status' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(hour_start_date_time)
ORDER BY (hour_start_date_time, organisation, operator_organisation, layer, client, version, commit_prefix, release_status)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Hourly canonical block counts per staking organisation and operator organisation, per consensus and execution client release resolved from block graffiti. Each block counts once per layer. release_status: commit_match (the commit is a release tag commit agreeing with any version the graffiti states), commit_untagged (a default or release branch commit between tags, version is the release it builds on, else the stated version, empty for a development build with no recent tag), commit_mismatch (the commit resolves to another release than the stated version, which some clients leave stale, version is the commit release), commit_ambiguous (the prefix matches several commits), commit_unmatched (no release or branch commit, a custom or fork build), commit_short (a 2 character commit), commit_zero (an all-zero commit), version_match or version_unmatched (a version string with no commit, matched to a release tag or not), codes_min (client codes without commits), no_commit (no version information) or none (unknown client). Rows whose commit does not resolve keep the version the graffiti states. Rows with neither have an empty version. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';
CREATE TABLE fct_block_graffiti_client_version_by_entity_hourly ON CLUSTER '{cluster}' AS fct_block_graffiti_client_version_by_entity_hourly_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_graffiti_client_version_by_entity_hourly_local,
    cityHash64(hour_start_date_time, organisation, operator_organisation, layer, client, version, commit_prefix, release_status)
)
COMMENT 'Hourly canonical block counts per staking organisation and operator organisation, per consensus and execution client release resolved from block graffiti. Each block counts once per layer. release_status: commit_match (the commit is a release tag commit agreeing with any version the graffiti states), commit_untagged (a default or release branch commit between tags, version is the release it builds on, else the stated version, empty for a development build with no recent tag), commit_mismatch (the commit resolves to another release than the stated version, which some clients leave stale, version is the commit release), commit_ambiguous (the prefix matches several commits), commit_unmatched (no release or branch commit, a custom or fork build), commit_short (a 2 character commit), commit_zero (an all-zero commit), version_match or version_unmatched (a version string with no commit, matched to a release tag or not), codes_min (client codes without commits), no_commit (no version information) or none (unknown client). Rows whose commit does not resolve keep the version the graffiti states. Rows with neither have an empty version. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE fct_block_graffiti_client_version_by_entity_weekly_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `week_start_date` Date COMMENT 'Start of the week period (Monday, UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `organisation` LowCardinality(String) COMMENT 'Organisation whose staking product holds the stake, from dim_validator_attribution as of the epoch, unknown when not attributed',
    `operator_organisation` LowCardinality(String) COMMENT 'Organisation that runs the validator keys, from dim_validator_attribution as of the epoch, unknown when not attributed',
    `entity` LowCardinality(String) ALIAS organisation COMMENT 'The organisation, under the column name readers used before the attribution roles',
    `layer` LowCardinality(String) COMMENT 'Client layer: consensus or execution' CODEC(ZSTD(1)),
    `client` LowCardinality(String) COMMENT 'Client named by the block graffiti, or unknown' CODEC(ZSTD(1)),
    `version` LowCardinality(String) COMMENT 'Release version the graffiti resolves to, else the version it states, empty when unresolved' CODEC(ZSTD(1)),
    `commit_prefix` LowCardinality(String) COMMENT 'Commit prefix from the graffiti, lowercase, empty when there is none' CODEC(ZSTD(1)),
    `release_status` LowCardinality(String) COMMENT 'How the version was resolved, see the table comment for values' CODEC(ZSTD(1)),
    `block_count` UInt32 COMMENT 'Number of canonical blocks with this client, version and release status' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfYear(week_start_date)
ORDER BY (week_start_date, organisation, operator_organisation, layer, client, version, commit_prefix, release_status)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Weekly (Monday to Sunday, UTC) canonical block counts per staking organisation and operator organisation, per consensus and execution client release resolved from block graffiti. Each block counts once per layer. release_status: commit_match (the commit is a release tag commit agreeing with any version the graffiti states), commit_untagged (a default or release branch commit between tags, version is the release it builds on, else the stated version, empty for a development build with no recent tag), commit_mismatch (the commit resolves to another release than the stated version, which some clients leave stale, version is the commit release), commit_ambiguous (the prefix matches several commits), commit_unmatched (no release or branch commit, a custom or fork build), commit_short (a 2 character commit), commit_zero (an all-zero commit), version_match or version_unmatched (a version string with no commit, matched to a release tag or not), codes_min (client codes without commits), no_commit (no version information) or none (unknown client). Rows whose commit does not resolve keep the version the graffiti states. Rows with neither have an empty version. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';
CREATE TABLE fct_block_graffiti_client_version_by_entity_weekly ON CLUSTER '{cluster}' AS fct_block_graffiti_client_version_by_entity_weekly_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_graffiti_client_version_by_entity_weekly_local,
    cityHash64(week_start_date, organisation, operator_organisation, layer, client, version, commit_prefix, release_status)
)
COMMENT 'Weekly (Monday to Sunday, UTC) canonical block counts per staking organisation and operator organisation, per consensus and execution client release resolved from block graffiti. Each block counts once per layer. release_status: commit_match (the commit is a release tag commit agreeing with any version the graffiti states), commit_untagged (a default or release branch commit between tags, version is the release it builds on, else the stated version, empty for a development build with no recent tag), commit_mismatch (the commit resolves to another release than the stated version, which some clients leave stale, version is the commit release), commit_ambiguous (the prefix matches several commits), commit_unmatched (no release or branch commit, a custom or fork build), commit_short (a 2 character commit), commit_zero (an all-zero commit), version_match or version_unmatched (a version string with no commit, matched to a release tag or not), codes_min (client codes without commits), no_commit (no version information) or none (unknown client). Rows whose commit does not resolve keep the version the graffiti states. Rows with neither have an empty version. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE fct_validator_stake_by_label_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the UTC day' CODEC(DoubleDelta, ZSTD(1)),
    `epoch` UInt32 COMMENT 'Epoch of the day''s snapshot, the same as fct_validator_stake_by_entity_daily' CODEC(DoubleDelta, ZSTD(1)),
    `role` LowCardinality(String) COMMENT 'Attribution role: organisation (whose staking product holds the stake), allocator (the product or module that chose the operator), operator_organisation (the company running the keys), operator (the single operator, such as a Lido node operator), principal (whose ETH it is, where Stakalytics names it) or custodian (who holds the withdrawal address, where Stakalytics names it)',
    `label` String COMMENT 'The role''s label from dim_validator_attribution as of the snapshot epoch, unknown when the validator has none' CODEC(ZSTD(1)),
    `active_validator_count` UInt32 COMMENT 'Active validators (active_ongoing, active_exiting, active_slashed) with this label' CODEC(ZSTD(1)),
    `active_effective_balance` UInt64 COMMENT 'Their effective balance in Gwei' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `epoch`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (`day_start_date`, `role`, `label`)
COMMENT 'Active validators and stake per day for each label of each attribution role. Each role''s rows of a day sum to the day in fct_validator_stake_by_entity_daily. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE fct_validator_stake_by_label_daily ON CLUSTER '{cluster}' AS fct_validator_stake_by_label_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_validator_stake_by_label_daily_local,
    cityHash64(`day_start_date`, `role`, `label`)
);

CREATE TABLE dim_validator_label_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `role` LowCardinality(String) COMMENT 'Attribution role: organisation (whose staking product holds the stake), allocator (the product or module that chose the operator), operator_organisation (the company running the keys), operator (the single operator, such as a Lido node operator), principal (whose ETH it is, where Stakalytics names it) or custodian (who holds the withdrawal address, where Stakalytics names it)',
    `label` String COMMENT 'The label, as dim_validator_attribution writes it' CODEC(ZSTD(1)),
    `display_name` String COMMENT 'Name to show: the Stakalytics entity name, else for an operator organisation the Stakalytics name of its validators'' most common operator, else for an organisation its retired MigaLabs name, else the label' CODEC(ZSTD(1)),
    `kind` LowCardinality(String) COMMENT 'Stakalytics entity kind, such as exchange or node_operator, empty when Stakalytics has no entity for the label',
    `url` String COMMENT 'The entity''s website, from Stakalytics' CODEC(ZSTD(1)),
    `source` LowCardinality(String) COMMENT 'Source most of its validators take this label from: stakalytics, rocketpool, cartographoor, dora, address_seed, address_match or whale_cluster',
    `basis` LowCardinality(String) COMMENT 'How most of them are known: derived, asserted, inferred or legacy, empty for principal and custodian',
    `method` LowCardinality(String) COMMENT 'Stakalytics method behind most of them, such as lido.signing_key or decision.attribute, empty for other sources',
    `validator_count` UInt32 COMMENT 'Active validators (active_ongoing, active_exiting or active_slashed in dim_validator) currently carrying the label. Labels whose validators have all exited stay with 0' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) ORDER BY (`role`, `label`)
COMMENT 'Every label of each attribution role with its display name and the evidence behind it. Names, kinds and websites come from Stakalytics (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE dim_validator_label ON CLUSTER '{cluster}' AS dim_validator_label_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    dim_validator_label_local,
    cityHash64(`role`, `label`)
);

ALTER TABLE fct_validator_count_by_entity_by_status_daily_local ON CLUSTER '{cluster}' COMMENT COLUMN entity 'Organisation from dim_validator_attribution as of the day, unknown when not attributed';
ALTER TABLE fct_validator_count_by_entity_by_status_daily_local ON CLUSTER '{cluster}' MODIFY COMMENT 'Daily validator count by organisation and status, from canonical_beacon_validators and dim_validator_attribution. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';
ALTER TABLE fct_validator_count_by_entity_by_status_daily ON CLUSTER '{cluster}' COMMENT COLUMN entity 'Organisation from dim_validator_attribution as of the day, unknown when not attributed';
ALTER TABLE fct_validator_count_by_entity_by_status_daily ON CLUSTER '{cluster}' MODIFY COMMENT 'Daily validator count by organisation and status, from canonical_beacon_validators and dim_validator_attribution. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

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
    'fct_validator_stake_by_label_daily'
) SETTINGS mutations_sync = 2;
