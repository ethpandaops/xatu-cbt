CREATE TABLE int_transaction_blob_fee_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt64 COMMENT 'The block number' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime64(3) COMMENT 'The block timestamp' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'The transaction index in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'The transaction hash' CODEC(ZSTD(1)),
    `from_address` String COMMENT 'The sender' CODEC(ZSTD(1)),
    `to_address` String COMMENT 'The recipient' CODEC(ZSTD(1)),
    `blob_count` UInt32 COMMENT 'Blobs the transaction carried' CODEC(ZSTD(1)),
    `blob_gas_used` UInt64 COMMENT 'Blob gas the transaction used' CODEC(ZSTD(1)),
    `blob_gas_price` UInt64 COMMENT 'Wei per blob gas the receipt charged' CODEC(ZSTD(1)),
    `max_fee_per_blob_gas` Nullable(UInt64) COMMENT 'The sender''s cap on the blob gas price, in wei' CODEC(ZSTD(1)),
    `fee_cap_headroom` Nullable(Float64) COMMENT 'max_fee_per_blob_gas / blob_gas_price' CODEC(ZSTD(1)),
    `blob_fee` UInt256 COMMENT 'blob_gas_used x blob_gas_price, in wei' CODEC(ZSTD(1)),
    `execution_fee` UInt256 COMMENT 'gas_used x effective_gas_price, in wei' CODEC(ZSTD(1)),
    `base_fee_per_gas` UInt64 COMMENT 'The block''s execution base fee, in wei' CODEC(ZSTD(1)),
    `blob_fee_below_reserve` Bool COMMENT '2^13 x base_fee_per_gas > 2^17 x blob_gas_price: the blob base fee is below the EIP-7918 reserve price, so the next block''s excess blob gas stops falling' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 201600)
ORDER BY (block_number, transaction_index)
COMMENT 'One row per blob transaction with the blob gas price paid, the sender''s cap and the EIP-7918 reserve price condition';

CREATE TABLE int_transaction_blob_fee ON CLUSTER '{cluster}'
AS int_transaction_blob_fee_local
ENGINE = Distributed('{cluster}', currentDatabase(), int_transaction_blob_fee_local, cityHash64(block_number));

CREATE TABLE fct_blob_fee_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `block_count` UInt32 COMMENT 'Blocks with blob transactions' CODEC(ZSTD(1)),
    `below_reserve_block_count` UInt32 COMMENT 'Blocks with blob transactions whose blob base fee was below the EIP-7918 reserve price' CODEC(ZSTD(1)),
    `blob_transaction_count` UInt32 COMMENT 'Blob transactions' CODEC(ZSTD(1)),
    `blob_count` UInt64 COMMENT 'Blobs' CODEC(ZSTD(1)),
    `sender_count` UInt32 COMMENT 'Distinct blob senders' CODEC(ZSTD(1)),
    `min_blob_gas_price` UInt64 COMMENT 'Lowest blob gas price paid, in wei' CODEC(ZSTD(1)),
    `p50_blob_gas_price` UInt64 COMMENT 'Median blob gas price paid per transaction, in wei' CODEC(ZSTD(1)),
    `p95_blob_gas_price` UInt64 COMMENT '95th percentile blob gas price paid per transaction, in wei' CODEC(ZSTD(1)),
    `max_blob_gas_price` UInt64 COMMENT 'Highest blob gas price paid, in wei' CODEC(ZSTD(1)),
    `blob_fee` UInt256 COMMENT 'Blob fees paid, in wei' CODEC(ZSTD(1)),
    `execution_fee` UInt256 COMMENT 'Execution fees the blob transactions paid, in wei' CODEC(ZSTD(1)),
    `p50_fee_cap_headroom` Nullable(Float64) COMMENT 'Median max_fee_per_blob_gas / blob_gas_price' CODEC(ZSTD(1)),
    `p05_fee_cap_headroom` Nullable(Float64) COMMENT '5th percentile max_fee_per_blob_gas / blob_gas_price' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date)
COMMENT 'Daily blob fees paid, against execution fees, fee-cap headroom and the EIP-7918 reserve price';

CREATE TABLE fct_blob_fee_daily ON CLUSTER '{cluster}'
AS fct_blob_fee_daily_local
ENGINE = Distributed('{cluster}', currentDatabase(), fct_blob_fee_daily_local, cityHash64(day_start_date));

CREATE TABLE fct_blob_fee_by_submitter_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `submitter_address` String COMMENT 'The address that sent the blob transactions, lower-case hex' CODEC(ZSTD(1)),
    `blob_transaction_count` UInt32 COMMENT 'Blob transactions' CODEC(ZSTD(1)),
    `blob_count` UInt64 COMMENT 'Blobs' CODEC(ZSTD(1)),
    `blob_fee` UInt256 COMMENT 'Blob fees paid, in wei' CODEC(ZSTD(1)),
    `execution_fee` UInt256 COMMENT 'Execution fees the blob transactions paid, in wei' CODEC(ZSTD(1)),
    `avg_blob_gas_price` UInt64 COMMENT 'Average blob gas price paid, in wei' CODEC(ZSTD(1)),
    `p50_fee_cap_headroom` Nullable(Float64) COMMENT 'Median max_fee_per_blob_gas / blob_gas_price' CODEC(ZSTD(1)),
    `min_fee_cap_headroom` Nullable(Float64) COMMENT 'Lowest max_fee_per_blob_gas / blob_gas_price' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, submitter_address)
COMMENT 'Daily blob fees per blob submitter';

CREATE TABLE fct_blob_fee_by_submitter_daily ON CLUSTER '{cluster}'
AS fct_blob_fee_by_submitter_daily_local
ENGINE = Distributed('{cluster}', currentDatabase(), fct_blob_fee_by_submitter_daily_local, cityHash64(day_start_date, submitter_address));
