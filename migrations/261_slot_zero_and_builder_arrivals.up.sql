CREATE TABLE fct_block_first_seen_at_epoch_start_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `slot` UInt32 COMMENT 'The first slot of the epoch' CODEC(DoubleDelta, ZSTD(1)),
    `slot_start_date_time` DateTime COMMENT 'The wall clock time when the slot started' CODEC(DoubleDelta, ZSTD(1)),
    `epoch` UInt32 COMMENT 'The epoch number containing the slot' CODEC(DoubleDelta, ZSTD(1)),
    `epoch_start_date_time` DateTime COMMENT 'The wall clock time when the epoch started' CODEC(DoubleDelta, ZSTD(1)),
    `block_root` String COMMENT 'The beacon block root' CODEC(ZSTD(1)),
    `proposer_validator_index` UInt32 COMMENT 'Validator scheduled to propose the slot' CODEC(ZSTD(1)),
    `operator_organisation` LowCardinality(String) COMMENT 'Organisation that runs the validator keys, from dim_validator_attribution as of the epoch, unknown when not attributed',
    `proposal_status` LowCardinality(String) COMMENT 'canonical or orphaned',
    `node_count` UInt32 COMMENT 'Beacon nodes whose first event for the block was block_gossip' CODEC(ZSTD(1)),
    `first_seen_p50_ms` UInt32 COMMENT 'Median across those nodes of when they first saw the block, in milliseconds from slot start' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(slot_start_date_time)
ORDER BY (slot_start_date_time, block_root)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'When the block at the first slot of each epoch reached beacon nodes, for canonical and orphaned blocks that at least one node first saw through block_gossip, with who proposed it. fct_block_first_seen_histogram_by_slot_in_epoch_daily counts the same times by day. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE fct_block_first_seen_at_epoch_start ON CLUSTER '{cluster}' AS fct_block_first_seen_at_epoch_start_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_first_seen_at_epoch_start_local,
    cityHash64(slot_start_date_time, block_root)
)
COMMENT 'When the block at the first slot of each epoch reached beacon nodes, for canonical and orphaned blocks that at least one node first saw through block_gossip, with who proposed it. fct_block_first_seen_histogram_by_slot_in_epoch_daily counts the same times by day. Attribution includes Stakalytics data (pintail.xyz/staking, CC BY 4.0)';

CREATE TABLE fct_block_first_seen_histogram_by_slot_in_epoch_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the UTC day' CODEC(DoubleDelta, ZSTD(1)),
    `slot_in_epoch_group` LowCardinality(String) COMMENT 'Slot position within the epoch: 0, 1 or 2-31',
    `proposal_status` LowCardinality(String) COMMENT 'canonical or orphaned',
    `bucket_lower_ms` UInt16 COMMENT 'Lower edge of a 100 ms bucket of the block''s median first-seen time across beacon nodes, in milliseconds from slot start. 12000 holds every later time' CODEC(ZSTD(1)),
    `block_count` UInt32 COMMENT 'Blocks in the bucket' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(day_start_date)
ORDER BY (day_start_date, slot_in_epoch_group, proposal_status, bucket_lower_ms)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Daily counts of canonical and orphaned blocks by when they reached beacon nodes, in 100 ms buckets, at slot 0, slot 1 and slots 2-31 of the epoch. A block''s time is its median across the nodes whose first event for it was block_gossip. Counts add up over any range of days, unlike the percentiles in fct_block_first_seen_by_slot_in_epoch_daily. A key that no longer has blocks on a day keeps a row of zeros';

CREATE TABLE fct_block_first_seen_histogram_by_slot_in_epoch_daily ON CLUSTER '{cluster}' AS fct_block_first_seen_histogram_by_slot_in_epoch_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_first_seen_histogram_by_slot_in_epoch_daily_local,
    cityHash64(day_start_date, slot_in_epoch_group, proposal_status, bucket_lower_ms)
)
COMMENT 'Daily counts of canonical and orphaned blocks by when they reached beacon nodes, in 100 ms buckets, at slot 0, slot 1 and slots 2-31 of the epoch. A block''s time is its median across the nodes whose first event for it was block_gossip. Counts add up over any range of days, unlike the percentiles in fct_block_first_seen_by_slot_in_epoch_daily. A key that no longer has blocks on a day keeps a row of zeros';

CREATE TABLE fct_block_payload_first_seen_histogram_by_builder_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the UTC day' CODEC(DoubleDelta, ZSTD(1)),
    `slot_in_epoch_group` LowCardinality(String) COMMENT 'Slot position within the epoch: 0, 1 or 2-31',
    `is_self_build` Bool COMMENT 'The proposer built the payload itself',
    `builder_index` UInt64 COMMENT 'The winning builder''s index, 0 for self-builds (see is_self_build)' CODEC(ZSTD(1)),
    `payload_outcome` LowCardinality(String) COMMENT 'full, empty (the next canonical block left the payload out) or unknown',
    `is_seen` Bool COMMENT 'At least one beacon node saw the payload envelope through execution_payload_gossip',
    `bucket_lower_ms` UInt16 COMMENT 'Lower edge of a 100 ms bucket of the payload''s median first-seen time across those nodes, in milliseconds from slot start. 12000 holds every later time. 0 when is_seen is false' CODEC(ZSTD(1)),
    `block_count` UInt32 COMMENT 'Canonical blocks in the bucket' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(day_start_date)
ORDER BY (day_start_date, slot_in_epoch_group, is_self_build, builder_index, payload_outcome, is_seen, bucket_lower_ms)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Gloas (ePBS): daily counts of canonical blocks by winning builder and by when their payload envelope reached beacon nodes, in 100 ms buckets, at slot 0, slot 1 and slots 2-31 of the epoch. A payload''s time is its median across the nodes that reported it. Summing every bucket gives a builder''s canonical blocks. Empty before Gloas. A key that no longer has blocks on a day keeps a row of zeros';

CREATE TABLE fct_block_payload_first_seen_histogram_by_builder_daily ON CLUSTER '{cluster}' AS fct_block_payload_first_seen_histogram_by_builder_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_payload_first_seen_histogram_by_builder_daily_local,
    cityHash64(day_start_date, slot_in_epoch_group, is_self_build, builder_index, payload_outcome, is_seen, bucket_lower_ms)
)
COMMENT 'Gloas (ePBS): daily counts of canonical blocks by winning builder and by when their payload envelope reached beacon nodes, in 100 ms buckets, at slot 0, slot 1 and slots 2-31 of the epoch. A payload''s time is its median across the nodes that reported it. Summing every bucket gives a builder''s canonical blocks. Empty before Gloas. A key that no longer has blocks on a day keeps a row of zeros';
