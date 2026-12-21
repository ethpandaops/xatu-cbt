CREATE TABLE fct_block_import_by_slot_in_epoch_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the UTC day' CODEC(DoubleDelta, ZSTD(1)),
    `slot_in_epoch_group` LowCardinality(String) COMMENT 'Slot position within the epoch: 0, 1 or 2-31',
    `consensus_client` LowCardinality(String) COMMENT 'Consensus client of the receiving Xatu node, with tysm counted as prysm',
    `observation_count` UInt32 COMMENT 'Node observations: one node seeing one canonical block arrive through block_gossip and later as head' CODEC(ZSTD(1)),
    `block_to_head_p50_ms` Nullable(Int32) COMMENT 'Median over the observations of the node''s head event minus its block_gossip arrival, in milliseconds. NULL when observation_count is 0' CODEC(ZSTD(1)),
    `new_payload_observation_count` UInt32 COMMENT 'Observations whose node also recorded a VALID engine_newPayload call for the block' CODEC(ZSTD(1)),
    `new_payload_p50_ms` Nullable(UInt32) COMMENT 'Median engine_newPayload duration over those observations, in milliseconds. NULL when there are none' CODEC(ZSTD(1)),
    `split_observation_count` UInt32 COMMENT 'Observations with a newPayload call for a pre-Gloas block, where the call sits between arrival and head' CODEC(ZSTD(1)),
    `arrival_to_new_payload_p50_ms` Nullable(Int32) COMMENT 'Median over those of the newPayload request minus the block_gossip arrival, in milliseconds. NULL when there are none' CODEC(ZSTD(1)),
    `new_payload_to_head_p50_ms` Nullable(Int32) COMMENT 'Median over those of the head event minus the end of the newPayload call, in milliseconds. NULL when there are none' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(day_start_date)
ORDER BY (day_start_date, slot_in_epoch_group, consensus_client)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Daily import times of canonical blocks on Xatu nodes at slot 0, slot 1 and slots 2-31 of the epoch, per receiving consensus client: block_gossip arrival to head, and where the node records engine_newPayload, its duration and, before Gloas, the time on either side of it. grandine and silver are left out, as their block_gossip fires at or after import, and so are teku and lighthouse for Gloas blocks, whose head events do not mark import. Percentiles cannot be combined across days. A key that no longer has observations on a day keeps a row of zeros';

CREATE TABLE fct_block_import_by_slot_in_epoch_daily ON CLUSTER '{cluster}' AS fct_block_import_by_slot_in_epoch_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_import_by_slot_in_epoch_daily_local,
    cityHash64(day_start_date, slot_in_epoch_group, consensus_client)
)
COMMENT 'Daily import times of canonical blocks on Xatu nodes at slot 0, slot 1 and slots 2-31 of the epoch, per receiving consensus client: block_gossip arrival to head, and where the node records engine_newPayload, its duration and, before Gloas, the time on either side of it. grandine and silver are left out, as their block_gossip fires at or after import, and so are teku and lighthouse for Gloas blocks, whose head events do not mark import. Percentiles cannot be combined across days. A key that no longer has observations on a day keeps a row of zeros';

CREATE TABLE fct_block_payload_first_seen_by_slot_in_epoch_daily_local ON CLUSTER '{cluster}'
(
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the UTC day' CODEC(DoubleDelta, ZSTD(1)),
    `slot_in_epoch_group` LowCardinality(String) COMMENT 'Slot position within the epoch: 0, 1 or 2-31',
    `payload_count` UInt32 COMMENT 'Canonical blocks with a delivered external-builder payload that a beacon node saw through execution_payload_gossip' CODEC(ZSTD(1)),
    `first_seen_p50_ms` Nullable(UInt32) COMMENT 'Median over those payloads of each payload''s median first-seen time across beacon nodes, in milliseconds from slot start. NULL when payload_count is 0' CODEC(ZSTD(1)),
    `first_seen_p90_ms` Nullable(UInt32) COMMENT '90th percentile over those payloads of each payload''s median first-seen time across beacon nodes, in milliseconds from slot start. NULL when payload_count is 0' CODEC(ZSTD(1)),
    `empty_payload_count` UInt32 COMMENT 'Canonical external-builder blocks whose payload the next canonical block left out (empty)' CODEC(ZSTD(1)),
    `empty_seen_count` UInt32 COMMENT 'Those empty payloads that a beacon node still saw through execution_payload_gossip' CODEC(ZSTD(1))
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}', updated_date_time)
PARTITION BY toStartOfMonth(day_start_date)
ORDER BY (day_start_date, slot_in_epoch_group)
SETTINGS deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'Gloas (ePBS): daily first-seen times of external builders'' payload envelopes at slot 0, slot 1 and slots 2-31 of the epoch, for canonical blocks whose payload was delivered, with the count of empty payloads and how many of them were still seen. Empty before Gloas. Percentiles cannot be combined across days. A key that no longer has payloads on a day keeps a row of zeros';

CREATE TABLE fct_block_payload_first_seen_by_slot_in_epoch_daily ON CLUSTER '{cluster}' AS fct_block_payload_first_seen_by_slot_in_epoch_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_payload_first_seen_by_slot_in_epoch_daily_local,
    cityHash64(day_start_date, slot_in_epoch_group)
)
COMMENT 'Gloas (ePBS): daily first-seen times of external builders'' payload envelopes at slot 0, slot 1 and slots 2-31 of the epoch, for canonical blocks whose payload was delivered, with the count of empty payloads and how many of them were still seen. Empty before Gloas. Percentiles cannot be combined across days. A key that no longer has payloads on a day keeps a row of zeros';
