CREATE TABLE fct_slot_payload_outcome_by_slot_in_epoch_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the UTC day' CODEC(DoubleDelta, ZSTD(1)),
    `slot_in_epoch` UInt8 COMMENT 'Zero-based slot offset within the epoch' CODEC(ZSTD(1)),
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
ORDER BY (day_start_date, slot_in_epoch)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Daily outcomes of scheduled block proposals at each of the 32 slot positions of the epoch, from fct_slot_payload_outcome: canonical, orphaned and missed proposals, and for canonical blocks whether the payload was full, empty or unknown. full_payload_count + empty_payload_count + unknown_payload_count = block_count';

CREATE TABLE fct_slot_payload_outcome_by_slot_in_epoch_daily ON CLUSTER '{cluster}' AS fct_slot_payload_outcome_by_slot_in_epoch_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_slot_payload_outcome_by_slot_in_epoch_daily_local,
    cityHash64(day_start_date, slot_in_epoch)
)
COMMENT 'Daily outcomes of scheduled block proposals at each of the 32 slot positions of the epoch, from fct_slot_payload_outcome: canonical, orphaned and missed proposals, and for canonical blocks whether the payload was full, empty or unknown. full_payload_count + empty_payload_count + unknown_payload_count = block_count';

CREATE TABLE fct_slot_payload_outcome_by_entity_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the UTC day' CODEC(DoubleDelta, ZSTD(1)),
    `slot_in_epoch_group` LowCardinality(String) COMMENT 'Slot position within the epoch: 0, 1 or 2-31',
    `organisation` LowCardinality(String) COMMENT 'Organisation whose staking product holds the stake, from dim_validator_attribution as of the epoch, unknown when not attributed',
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
ORDER BY (day_start_date, slot_in_epoch_group, organisation, operator_organisation)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Daily outcomes of scheduled block proposals per staking organisation and operator organisation, at slot 0, slot 1 and slots 2-31 of the epoch, from fct_slot_payload_outcome. Validators map to their organisation and operator organisation in dim_validator_attribution as of the epoch, and validators it does not name are unknown, so the rows of a day sum to fct_slot_payload_outcome_by_slot_in_epoch_daily. A key that no longer has proposals on a day keeps a row of zeros. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE fct_slot_payload_outcome_by_entity_daily ON CLUSTER '{cluster}' AS fct_slot_payload_outcome_by_entity_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_slot_payload_outcome_by_entity_daily_local,
    cityHash64(day_start_date, slot_in_epoch_group, organisation, operator_organisation)
)
COMMENT 'Daily outcomes of scheduled block proposals per staking organisation and operator organisation, at slot 0, slot 1 and slots 2-31 of the epoch, from fct_slot_payload_outcome. Validators map to their organisation and operator organisation in dim_validator_attribution as of the epoch, and validators it does not name are unknown, so the rows of a day sum to fct_slot_payload_outcome_by_slot_in_epoch_daily. A key that no longer has proposals on a day keeps a row of zeros. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE fct_block_first_seen_by_slot_in_epoch_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the UTC day' CODEC(DoubleDelta, ZSTD(1)),
    `slot_in_epoch_group` LowCardinality(String) COMMENT 'Slot position within the epoch: 0, 1 or 2-31',
    `proposal_status` LowCardinality(String) COMMENT 'canonical or orphaned',
    `block_count` UInt32 COMMENT 'Blocks with at least one beacon node first seeing them through block_gossip' CODEC(ZSTD(1)),
    `first_seen_p50_ms` Nullable(UInt32) COMMENT 'Median over the blocks of each block''s median first-seen time across beacon nodes, in milliseconds from slot start. NULL when block_count is 0' CODEC(ZSTD(1)),
    `first_seen_p90_ms` Nullable(UInt32) COMMENT '90th percentile over the blocks of each block''s median first-seen time across beacon nodes, in milliseconds from slot start. NULL when block_count is 0' CODEC(ZSTD(1)),
    `after_3s_block_count` UInt32 COMMENT 'Blocks whose median first-seen time was after 3 s, the attestation deadline from Gloas on' CODEC(ZSTD(1)),
    `after_4s_block_count` UInt32 COMMENT 'Blocks whose median first-seen time was after 4 s, the attestation deadline before Gloas' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(day_start_date)
ORDER BY (day_start_date, slot_in_epoch_group, proposal_status)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Daily first-seen times of proposed blocks at slot 0, slot 1 and slots 2-31 of the epoch, for canonical and orphaned blocks. A block''s time is the median across beacon nodes whose first event for it was block_gossip. Percentiles cannot be combined across days, but the after-deadline counts can. A key that no longer has blocks on a day keeps a row of zeros';

CREATE TABLE fct_block_first_seen_by_slot_in_epoch_daily ON CLUSTER '{cluster}' AS fct_block_first_seen_by_slot_in_epoch_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_first_seen_by_slot_in_epoch_daily_local,
    cityHash64(day_start_date, slot_in_epoch_group, proposal_status)
)
COMMENT 'Daily first-seen times of proposed blocks at slot 0, slot 1 and slots 2-31 of the epoch, for canonical and orphaned blocks. A block''s time is the median across beacon nodes whose first event for it was block_gossip. Percentiles cannot be combined across days, but the after-deadline counts can. A key that no longer has blocks on a day keeps a row of zeros';
