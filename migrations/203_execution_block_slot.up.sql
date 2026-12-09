CREATE TABLE int_execution_block_slot_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt64 COMMENT 'The block number' CODEC(DoubleDelta, ZSTD(1)),
    `block_hash` FixedString(66) COMMENT 'The execution block hash' CODEC(ZSTD(1)),
    `block_date_time` DateTime64(3) COMMENT 'The block timestamp' CODEC(DoubleDelta, ZSTD(1)),
    `slot` UInt64 COMMENT 'The beacon slot from the block header' CODEC(DoubleDelta, ZSTD(1)),
    `size` Nullable(UInt64) COMMENT 'The RLP-encoded block size in bytes' CODEC(ZSTD(1)),
    `gas_used` UInt64 COMMENT 'The block gas used' CODEC(ZSTD(1)),
    `gas_limit` UInt64 COMMENT 'The block gas limit' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 201600)
ORDER BY (block_number)
COMMENT 'Execution block to beacon slot, from the EIP-7843 slot_number header field';

CREATE TABLE int_execution_block_slot ON CLUSTER '{cluster}'
AS int_execution_block_slot_local
ENGINE = Distributed('{cluster}', currentDatabase(), int_execution_block_slot_local, cityHash64(block_number));

CREATE TABLE fct_execution_block_size_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `block_count` UInt32 COMMENT 'Blocks with a size' CODEC(ZSTD(1)),
    `total_size` UInt64 COMMENT 'Bytes across the blocks' CODEC(ZSTD(1)),
    `avg_size` UInt64 COMMENT 'Average block size in bytes' CODEC(ZSTD(1)),
    `p50_size` UInt64 COMMENT 'Median block size in bytes' CODEC(ZSTD(1)),
    `p95_size` UInt64 COMMENT '95th percentile block size in bytes' CODEC(ZSTD(1)),
    `max_size` UInt64 COMMENT 'Largest block in bytes' CODEC(ZSTD(1)),
    `max_size_cap_share` Float64 COMMENT 'Largest block / 8,388,608, the EIP-7934 MAX_RLP_BLOCK_SIZE' CODEC(ZSTD(1)),
    `bytes_per_mgas` Float64 COMMENT 'Bytes per million gas used' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date)
COMMENT 'Daily RLP size of execution blocks against the EIP-7934 cap';

CREATE TABLE fct_execution_block_size_daily ON CLUSTER '{cluster}'
AS fct_execution_block_size_daily_local
ENGINE = Distributed('{cluster}', currentDatabase(), fct_execution_block_size_daily_local, cityHash64(day_start_date));
