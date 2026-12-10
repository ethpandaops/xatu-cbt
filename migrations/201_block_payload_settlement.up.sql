CREATE TABLE fct_block_payload_settlement_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `slot` UInt32 COMMENT 'The slot number' CODEC(DoubleDelta, ZSTD(1)),
    `slot_start_date_time` DateTime COMMENT 'The wall clock time when the slot started' CODEC(DoubleDelta, ZSTD(1)),
    `epoch` UInt32 COMMENT 'The epoch number' CODEC(DoubleDelta, ZSTD(1)),
    `epoch_start_date_time` DateTime COMMENT 'The wall clock time when the epoch started' CODEC(DoubleDelta, ZSTD(1)),
    `block_root` String COMMENT 'The beacon block root' CODEC(ZSTD(1)),
    `builder_index` UInt64 COMMENT 'The winning builder''s index, 0 for a self-build (see is_self_build)' CODEC(ZSTD(1)),
    `is_self_build` Bool COMMENT 'The proposer built the payload itself' CODEC(ZSTD(1)),
    `block_hash` FixedString(66) COMMENT 'The execution block hash the bid committed to' CODEC(ZSTD(1)),
    `fee_recipient` String COMMENT 'The address the bid pays, lower-case hex' CODEC(ZSTD(1)),
    `value` UInt128 COMMENT 'The bid value in wei' CODEC(ZSTD(1)),
    `execution_payment` UInt128 COMMENT 'The payment the builder promised inside the payload, in wei, which the chain does not enforce' CODEC(ZSTD(1)),
    `payload_delivered` Bool COMMENT 'The next canonical block builds on this payload' CODEC(ZSTD(1)),
    `payment_status` LowCardinality(String) COMMENT 'no_payment for a zero bid, paid when a builder withdrawal paid it within 96 slots, otherwise unpaid',
    `paid_slot` Nullable(UInt32) COMMENT 'The slot whose withdrawals paid the bid' CODEC(ZSTD(1)),
    `settlement_delay_slots` Nullable(UInt32) COMMENT 'Slots from the bid to its payment' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(slot_start_date_time)
ORDER BY (slot_start_date_time, block_root)
COMMENT 'Gloas (ePBS): per canonical block, whether the winning builder delivered its payload and whether the chain paid its bid';

CREATE TABLE fct_block_payload_settlement ON CLUSTER '{cluster}'
AS fct_block_payload_settlement_local
ENGINE = Distributed('{cluster}', currentDatabase(), fct_block_payload_settlement_local, cityHash64(slot_start_date_time, block_root));

CREATE TABLE fct_builder_performance_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `builder_index` UInt64 COMMENT 'The builder''s index, 0 for self-builds (see is_self_build)' CODEC(ZSTD(1)),
    `is_self_build` Bool COMMENT 'The row counts self-builds' CODEC(ZSTD(1)),
    `blocks_won` UInt32 COMMENT 'Canonical blocks whose winning bid was the builder''s' CODEC(ZSTD(1)),
    `delivered_count` UInt32 COMMENT 'Won blocks whose payload became canonical' CODEC(ZSTD(1)),
    `withheld_count` UInt32 COMMENT 'Won blocks whose payload did not become canonical' CODEC(ZSTD(1)),
    `paid_count` UInt32 COMMENT 'Non-zero bids a builder withdrawal paid' CODEC(ZSTD(1)),
    `unpaid_count` UInt32 COMMENT 'Non-zero bids no builder withdrawal paid within 96 slots' CODEC(ZSTD(1)),
    `value` UInt128 COMMENT 'Sum of the won bids, in wei' CODEC(ZSTD(1)),
    `paid_value` UInt128 COMMENT 'Sum of the paid bids, in wei' CODEC(ZSTD(1)),
    `unpaid_value` UInt128 COMMENT 'Sum of the unpaid bids, in wei' CODEC(ZSTD(1)),
    `execution_payment` UInt128 COMMENT 'Sum of the promised in-payload payments, in wei' CODEC(ZSTD(1)),
    `avg_settlement_delay_slots` Nullable(Float64) COMMENT 'Average slots from bid to payment over the paid bids' CODEC(ZSTD(1)),
    `max_settlement_delay_slots` Nullable(UInt32) COMMENT 'Longest slots from bid to payment over the paid bids' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, is_self_build, builder_index)
COMMENT 'Gloas (ePBS): per day and builder, blocks won, payloads delivered and bids paid';

CREATE TABLE fct_builder_performance_daily ON CLUSTER '{cluster}'
AS fct_builder_performance_daily_local
ENGINE = Distributed('{cluster}', currentDatabase(), fct_builder_performance_daily_local, cityHash64(day_start_date, builder_index));
