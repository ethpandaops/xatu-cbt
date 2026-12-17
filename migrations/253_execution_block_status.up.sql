CREATE TABLE fct_execution_block_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'The block timestamp' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt64 COMMENT 'The block number' CODEC(DoubleDelta, ZSTD(1)),
    `block_hash` FixedString(66) COMMENT 'The block hash' CODEC(ZSTD(1)),
    `parent_hash` FixedString(66) COMMENT 'The parent block hash' CODEC(ZSTD(1)),
    `author` Nullable(String) COMMENT 'The block author' CODEC(ZSTD(1)),
    `gas_used` Nullable(UInt64) COMMENT 'The block gas used' CODEC(ZSTD(1)),
    `gas_limit` UInt64 COMMENT 'The block gas limit' CODEC(ZSTD(1)),
    `base_fee_per_gas` Nullable(UInt64) COMMENT 'The block base fee per gas' CODEC(ZSTD(1)),
    `status` LowCardinality(String) COMMENT 'canonical for the finalized block at its height, orphaned for a block seen at head that lost its height to another' CODEC(ZSTD(1)),
    `collector_count` UInt8 COMMENT 'How many head collectors saw the block, 0 for a canonical block none of them saw' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(block_date_time)
ORDER BY (block_number, block_hash)
COMMENT 'Execution blocks from the first head block on, with their status: every finalized block as canonical, and every block seen at head that lost its height to another as orphaned';

CREATE TABLE fct_execution_block ON CLUSTER '{cluster}' AS fct_execution_block_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_execution_block_local,
    cityHash64(block_number, block_hash)
);

CREATE TABLE fct_execution_reorg_hourly_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `hour_start_date_time` DateTime COMMENT 'Start of the hour of the reorg''s first orphaned block' CODEC(DoubleDelta, ZSTD(1)),
    `depth` UInt16 COMMENT 'Heights the orphaned branch spans, following parent hashes' CODEC(ZSTD(1)),
    `reorg_count` UInt32 COMMENT 'Number of execution reorgs of this depth' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(hour_start_date_time)
ORDER BY (hour_start_date_time, depth)
COMMENT 'Hourly execution reorg counts by depth, from the orphaned blocks in fct_execution_block. A reorg is a block seen at head that lost its height, with the blocks built on it. That includes a payload replaced without a beacon reorg, such as a canonical beacon block whose payload the next slot rebuilt at the same height (hoodi block 4,230,583), so it can exceed fct_reorg_hourly for the same period';

CREATE TABLE fct_execution_reorg_hourly ON CLUSTER '{cluster}' AS fct_execution_reorg_hourly_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_execution_reorg_hourly_local,
    cityHash64(hour_start_date_time)
);

CREATE TABLE fct_execution_reorg_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Day of the reorg''s first orphaned block' CODEC(DoubleDelta, ZSTD(1)),
    `depth` UInt16 COMMENT 'Heights the orphaned branch spans, following parent hashes' CODEC(ZSTD(1)),
    `reorg_count` UInt32 COMMENT 'Number of execution reorgs of this depth' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, depth)
COMMENT 'Daily execution reorg counts by depth, from the orphaned blocks in fct_execution_block. A reorg is a block seen at head that lost its height, with the blocks built on it. That includes a payload replaced without a beacon reorg, such as a canonical beacon block whose payload the next slot rebuilt at the same height (hoodi block 4,230,583), so it can exceed fct_reorg_daily for the same period';

CREATE TABLE fct_execution_reorg_daily ON CLUSTER '{cluster}' AS fct_execution_reorg_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_execution_reorg_daily_local,
    cityHash64(day_start_date)
);
