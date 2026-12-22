CREATE TABLE int_slot_proposer_client_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `slot` UInt32 COMMENT 'Slot number' CODEC(DoubleDelta, ZSTD(1)),
    `slot_start_date_time` DateTime COMMENT 'Start of the slot' CODEC(DoubleDelta, ZSTD(1)),
    `proposer_validator_index` UInt32 COMMENT 'Validator scheduled to propose the slot' CODEC(ZSTD(1)),
    `consensus_client` LowCardinality(String) COMMENT 'Consensus client parsed from graffiti, unknown when client_source is none',
    `client_source` LowCardinality(String) COMMENT 'Where consensus_client comes from: graffiti (the slot''s own block names it), inferred (the latest earlier canonical block of the same proposer within 365 days names it) or none'
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(slot_start_date_time)
ORDER BY (slot_start_date_time, slot)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Approximate consensus client of every scheduled proposal in fct_slot_payload_outcome, from graffiti only. A canonical or orphaned block that names its client in its graffiti uses it. Otherwise, including every missed slot, the proposer''s latest earlier canonical block within 365 days that names a client stands in. Graffiti is optional and set by the operator, so many slots have no client and an inferred one can be out of date';

CREATE TABLE int_slot_proposer_client ON CLUSTER '{cluster}' AS int_slot_proposer_client_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_slot_proposer_client_local,
    cityHash64(slot_start_date_time)
)
COMMENT 'Approximate consensus client of every scheduled proposal in fct_slot_payload_outcome, from graffiti only. A canonical or orphaned block that names its client in its graffiti uses it. Otherwise, including every missed slot, the proposer''s latest earlier canonical block within 365 days that names a client stands in. Graffiti is optional and set by the operator, so many slots have no client and an inferred one can be out of date';

CREATE TABLE fct_slot_payload_outcome_by_client_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the UTC day' CODEC(DoubleDelta, ZSTD(1)),
    `slot_in_epoch_group` LowCardinality(String) COMMENT 'Slot position within the epoch: 0, 1 or 2-31',
    `consensus_client` LowCardinality(String) COMMENT 'Approximate consensus client of the proposer from int_slot_proposer_client, unknown when graffiti names none',
    `client_source` LowCardinality(String) COMMENT 'Where consensus_client comes from: graffiti, inferred or none',
    `slot_count` UInt32 COMMENT 'Scheduled proposals: block_count + orphaned_block_count + missed_slot_count' CODEC(ZSTD(1)),
    `block_count` UInt32 COMMENT 'Proposals whose block made the finalized chain' CODEC(ZSTD(1)),
    `orphaned_block_count` UInt32 COMMENT 'Proposals whose block was seen but did not make the finalized chain' CODEC(ZSTD(1)),
    `missed_slot_count` UInt32 COMMENT 'Proposals where no block was seen' CODEC(ZSTD(1)),
    `full_payload_count` UInt32 COMMENT 'Canonical blocks whose execution payload was delivered. Every canonical block before Gloas is full' CODEC(ZSTD(1)),
    `empty_payload_count` UInt32 COMMENT 'Canonical blocks the next canonical block built on without their payload. Gloas (ePBS) only' CODEC(ZSTD(1)),
    `unknown_payload_count` UInt32 COMMENT 'Canonical Gloas blocks without a canonical bid or successor to judge them by' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(day_start_date)
ORDER BY (day_start_date, slot_in_epoch_group, consensus_client, client_source)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Approximate daily outcomes of scheduled block proposals per consensus client of the proposer, at slot 0, slot 1 and slots 2-31 of the epoch, from fct_slot_payload_outcome and int_slot_proposer_client. client_source says whether the client came from the block''s own graffiti, was inferred from the proposer''s earlier graffiti, or is unknown, so the rows of a day sum to fct_slot_payload_outcome_by_slot_in_epoch_daily. A key that no longer has proposals on a day keeps a row of zeros';

CREATE TABLE fct_slot_payload_outcome_by_client_daily ON CLUSTER '{cluster}' AS fct_slot_payload_outcome_by_client_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_slot_payload_outcome_by_client_daily_local,
    cityHash64(day_start_date, slot_in_epoch_group, consensus_client, client_source)
)
COMMENT 'Approximate daily outcomes of scheduled block proposals per consensus client of the proposer, at slot 0, slot 1 and slots 2-31 of the epoch, from fct_slot_payload_outcome and int_slot_proposer_client. client_source says whether the client came from the block''s own graffiti, was inferred from the proposer''s earlier graffiti, or is unknown, so the rows of a day sum to fct_slot_payload_outcome_by_slot_in_epoch_daily. A key that no longer has proposals on a day keeps a row of zeros';

CREATE TABLE fct_slot_payload_outcome_by_client_entity_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the UTC day' CODEC(DoubleDelta, ZSTD(1)),
    `slot_in_epoch_group` LowCardinality(String) COMMENT 'Slot position within the epoch: 0, 1 or 2-31',
    `consensus_client` LowCardinality(String) COMMENT 'Approximate consensus client of the proposer from int_slot_proposer_client, unknown when graffiti names none',
    `operator_organisation` LowCardinality(String) COMMENT 'Organisation that runs the validator keys, from dim_validator_attribution as of the epoch, unknown when not attributed',
    `slot_count` UInt32 COMMENT 'Scheduled proposals: block_count + orphaned_block_count + missed_slot_count' CODEC(ZSTD(1)),
    `block_count` UInt32 COMMENT 'Proposals whose block made the finalized chain' CODEC(ZSTD(1)),
    `orphaned_block_count` UInt32 COMMENT 'Proposals whose block was seen but did not make the finalized chain' CODEC(ZSTD(1)),
    `missed_slot_count` UInt32 COMMENT 'Proposals where no block was seen' CODEC(ZSTD(1)),
    `full_payload_count` UInt32 COMMENT 'Canonical blocks whose execution payload was delivered. Every canonical block before Gloas is full' CODEC(ZSTD(1)),
    `empty_payload_count` UInt32 COMMENT 'Canonical blocks the next canonical block built on without their payload. Gloas (ePBS) only' CODEC(ZSTD(1)),
    `unknown_payload_count` UInt32 COMMENT 'Canonical Gloas blocks without a canonical bid or successor to judge them by' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(day_start_date)
ORDER BY (day_start_date, slot_in_epoch_group, consensus_client, operator_organisation)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Approximate daily outcomes of scheduled block proposals per consensus client of the proposer and operator organisation, at slot 0, slot 1 and slots 2-31 of the epoch, so a client''s figures can be read without its largest operator. Clients come from int_slot_proposer_client and operators from fct_block_proposer_by_entity. A key that no longer has proposals on a day keeps a row of zeros. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE fct_slot_payload_outcome_by_client_entity_daily ON CLUSTER '{cluster}' AS fct_slot_payload_outcome_by_client_entity_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_slot_payload_outcome_by_client_entity_daily_local,
    cityHash64(day_start_date, slot_in_epoch_group, consensus_client, operator_organisation)
)
COMMENT 'Approximate daily outcomes of scheduled block proposals per consensus client of the proposer and operator organisation, at slot 0, slot 1 and slots 2-31 of the epoch, so a client''s figures can be read without its largest operator. Clients come from int_slot_proposer_client and operators from fct_block_proposer_by_entity. A key that no longer has proposals on a day keeps a row of zeros. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';
