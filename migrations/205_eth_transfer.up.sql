CREATE TABLE int_transaction_eth_transfer_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt64 COMMENT 'The block number' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime64(3) COMMENT 'The block timestamp' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'The transaction index in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'The transaction hash' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'The log index in the block' CODEC(ZSTD(1)),
    `sender` String COMMENT 'The address the ETH left, lower-case hex' CODEC(ZSTD(1)),
    `recipient` String COMMENT 'The address the ETH reached, lower-case hex' CODEC(ZSTD(1)),
    `value` UInt256 COMMENT 'ETH moved, in wei' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 201600)
ORDER BY (block_number, transaction_hash, log_index)
COMMENT 'One row per EIP-7708 ETH Transfer log';

CREATE TABLE int_transaction_eth_transfer ON CLUSTER '{cluster}'
AS int_transaction_eth_transfer_local
ENGINE = Distributed('{cluster}', currentDatabase(), int_transaction_eth_transfer_local, cityHash64(block_number));

CREATE TABLE fct_eth_transfer_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `transfer_count` UInt32 COMMENT 'EIP-7708 Transfer logs' CODEC(ZSTD(1)),
    `transaction_count` UInt32 COMMENT 'Transactions that moved ETH' CODEC(ZSTD(1)),
    `value` UInt256 COMMENT 'ETH moved, in wei' CODEC(ZSTD(1)),
    `sender_count` UInt32 COMMENT 'Distinct senders' CODEC(ZSTD(1)),
    `recipient_count` UInt32 COMMENT 'Distinct recipients' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date)
COMMENT 'Daily ETH moved, from the EIP-7708 Transfer logs';

CREATE TABLE fct_eth_transfer_daily ON CLUSTER '{cluster}'
AS fct_eth_transfer_daily_local
ENGINE = Distributed('{cluster}', currentDatabase(), fct_eth_transfer_daily_local, cityHash64(day_start_date));
