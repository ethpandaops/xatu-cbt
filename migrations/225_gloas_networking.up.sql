CREATE TABLE fct_gossipsub_message_by_node_by_topic_hourly_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(ZSTD(1)),
    `hour_start_date_time` DateTime COMMENT 'Start of the UTC hour' CODEC(ZSTD(1)),
    `meta_client_name` LowCardinality(String) COMMENT 'Sentry observing the events' CODEC(ZSTD(1)),
    `topic_fork_digest_value` LowCardinality(String) COMMENT 'Fork digest in the topic' CODEC(ZSTD(1)),
    `topic_name` LowCardinality(String) COMMENT 'GossipSub topic name' CODEC(ZSTD(1)),
    `delivered_count` UInt64 COMMENT 'Delivered trace events' CODEC(ZSTD(1)),
    `duplicate_count` UInt64 COMMENT 'Duplicate trace events' CODEC(ZSTD(1)),
    `rejected_count` UInt64 COMMENT 'Rejected trace events' CODEC(ZSTD(1)),
    `unique_message_count` UInt64 COMMENT 'Distinct nonempty message IDs across all three event types' CODEC(ZSTD(1)),
    `delivered_bytes` UInt64 COMMENT 'Sum of reported message sizes for delivered events in bytes' CODEC(ZSTD(1)),
    `duplicate_bytes` UInt64 COMMENT 'Sum of reported message sizes for duplicate events in bytes' CODEC(ZSTD(1)),
    `rejected_bytes` UInt64 COMMENT 'Sum of reported message sizes for rejected events in bytes' CODEC(ZSTD(1)),
    `unique_peer_count` UInt64 COMMENT 'Distinct nonzero peer keys across all three event types' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(hour_start_date_time)
ORDER BY (`hour_start_date_time`, `meta_client_name`, `topic_fork_digest_value`, `topic_name`)
COMMENT 'GossipSub remote message observations by UTC hour, sentry, fork digest and topic';

CREATE TABLE fct_gossipsub_message_by_node_by_topic_hourly ON CLUSTER '{cluster}' AS fct_gossipsub_message_by_node_by_topic_hourly_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_gossipsub_message_by_node_by_topic_hourly_local,
    cityHash64(`hour_start_date_time`, `meta_client_name`, `topic_fork_digest_value`, `topic_name`)
);

CREATE TABLE fct_block_arrival_by_node_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(ZSTD(1)),
    `slot` UInt32 COMMENT 'Beacon slot' CODEC(ZSTD(1)),
    `slot_start_date_time` DateTime COMMENT 'Start of the slot in UTC' CODEC(ZSTD(1)),
    `epoch` UInt32 COMMENT 'Epoch containing the slot' CODEC(ZSTD(1)),
    `epoch_start_date_time` DateTime COMMENT 'Start of the epoch in UTC' CODEC(ZSTD(1)),
    `block_root` String COMMENT 'Observed beacon block root' CODEC(ZSTD(1)),
    `meta_client_name` LowCardinality(String) COMMENT 'Sentry observing the events' CODEC(ZSTD(1)),
    `source` LowCardinality(String) COMMENT 'gossipsub or beacon_api' CODEC(ZSTD(1)),
    `block_seen_ms` Nullable(Int64) COMMENT 'First block gossip in milliseconds from slot start' CODEC(ZSTD(1)),
    `payload_seen_ms` Nullable(Int64) COMMENT 'First envelope gossip in milliseconds from slot start' CODEC(ZSTD(1)),
    `first_column_seen_ms` Nullable(Int64) COMMENT 'First observed full column sidecar in milliseconds from slot start' CODEC(ZSTD(1)),
    `last_column_seen_ms` Nullable(Int64) COMMENT 'Latest first observation among distinct full sidecars in milliseconds from slot start' CODEC(ZSTD(1)),
    `column_count` UInt64 COMMENT 'Distinct column indices observed' CODEC(ZSTD(1)),
    `payload_available_ms` Nullable(Int64) COMMENT 'Beacon API payload availability time in milliseconds from slot start' CODEC(ZSTD(1)),
    `payload_minus_block_ms` Nullable(Int64) COMMENT 'Envelope minus block arrival in milliseconds, negative when the envelope arrived first' CODEC(ZSTD(1)),
    `first_column_minus_block_ms` Nullable(Int64) COMMENT 'First full column minus block arrival in milliseconds, negative when the column arrived first' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(slot_start_date_time)
ORDER BY (`slot_start_date_time`, `block_root`, `meta_client_name`, `source`)
COMMENT 'First observations per block root, sentry and source family. Missing events have null times';

CREATE TABLE fct_block_arrival_by_node ON CLUSTER '{cluster}' AS fct_block_arrival_by_node_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_arrival_by_node_local,
    cityHash64(`slot_start_date_time`, `block_root`, `meta_client_name`, `source`)
);

CREATE TABLE fct_slot_payload_outcome_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(ZSTD(1)),
    `slot` UInt32 COMMENT 'Beacon slot' CODEC(ZSTD(1)),
    `slot_start_date_time` DateTime COMMENT 'Start of the slot in UTC' CODEC(ZSTD(1)),
    `epoch` UInt32 COMMENT 'Epoch containing the slot' CODEC(ZSTD(1)),
    `epoch_start_date_time` DateTime COMMENT 'Start of the epoch in UTC' CODEC(ZSTD(1)),
    `slot_in_epoch` UInt8 COMMENT 'Zero-based slot offset within the epoch' CODEC(ZSTD(1)),
    `proposer_validator_index` UInt32 COMMENT 'Scheduled proposer validator index' CODEC(ZSTD(1)),
    `block_root` Nullable(String) COMMENT 'Canonical or orphaned beacon root, null for missed proposals' CODEC(ZSTD(1)),
    `proposal_status` LowCardinality(String) COMMENT 'canonical, orphaned or missed' CODEC(ZSTD(1)),
    `payload_outcome` LowCardinality(String) COMMENT 'full, empty, missed (including orphaned) or unknown if either canonical bid is missing' CODEC(ZSTD(1)),
    `builder_index` Nullable(UInt64) COMMENT 'Winning builder index, null without a canonical bid. Self-builds store 0, which is also a real builder, so check is_self_build' CODEC(ZSTD(1)),
    `is_self_build` Nullable(Bool) COMMENT 'True for a self-build, null without a canonical bid' CODEC(ZSTD(1)),
    `ptc_validators` Nullable(UInt32) COMMENT 'Included PTC votes, zero when none were included and null without a PTC record' CODEC(ZSTD(1)),
    `payload_present_votes` Nullable(UInt32) COMMENT 'Included PTC votes for payload presence' CODEC(ZSTD(1)),
    `blob_data_available_votes` Nullable(UInt32) COMMENT 'Included PTC votes for blob availability' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(slot_start_date_time)
ORDER BY (`slot_start_date_time`)
COMMENT 'Canonical execution outcome for each scheduled proposal, independent of the PTC verdict';

CREATE TABLE fct_slot_payload_outcome ON CLUSTER '{cluster}' AS fct_slot_payload_outcome_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_slot_payload_outcome_local,
    cityHash64(`slot_start_date_time`)
);
