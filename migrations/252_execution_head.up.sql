CREATE TABLE fct_execution_block_head_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'The block timestamp' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt64 COMMENT 'The block number' CODEC(DoubleDelta, ZSTD(1)),
    `block_hash` FixedString(66) COMMENT 'The block hash' CODEC(ZSTD(1)),
    `parent_hash` FixedString(66) COMMENT 'The parent block hash' CODEC(ZSTD(1)),
    `author` Nullable(String) COMMENT 'The block author' CODEC(ZSTD(1)),
    `gas_used` Nullable(UInt64) COMMENT 'The block gas used' CODEC(ZSTD(1)),
    `gas_limit` UInt64 COMMENT 'The block gas limit' CODEC(ZSTD(1)),
    `base_fee_per_gas` Nullable(UInt64) COMMENT 'The block base fee per gas' CODEC(ZSTD(1)),
    `blob_gas_used` Nullable(UInt64) COMMENT 'The blob gas used by the block (EIP-4844). Null before Cancun' CODEC(ZSTD(1)),
    `excess_blob_gas` Nullable(UInt64) COMMENT 'The excess blob gas of the block (EIP-4844). Null before Cancun' CODEC(ZSTD(1)),
    `transaction_count` UInt32 COMMENT 'The number of transactions in the block' CODEC(ZSTD(1)),
    `log_count` Nullable(UInt32) COMMENT 'The number of logs in the block. Null when no collector''s node served the block''s receipts, which happens for a block none of them adopted' CODEC(ZSTD(1)),
    `collector_count` UInt8 COMMENT 'How many head collectors saw the block' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(block_date_time)
ORDER BY (block_number, block_hash)
COMMENT 'Execution blocks seen at chain head, one row per block hash, including blocks later orphaned. A contested height has one row per competing block. fct_execution_block says which one became canonical';

CREATE TABLE fct_execution_block_head ON CLUSTER '{cluster}' AS fct_execution_block_head_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_execution_block_head_local,
    cityHash64(block_number, block_hash)
);

CREATE TABLE fct_execution_transaction_head_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'The block timestamp' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt64 COMMENT 'The block number' CODEC(DoubleDelta, ZSTD(1)),
    `block_hash` FixedString(66) COMMENT 'The hash of the block that holds the transaction' CODEC(ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'The position of the transaction in the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'The transaction hash' CODEC(ZSTD(1)),
    `nonce` UInt64 COMMENT 'The transaction nonce' CODEC(ZSTD(1)),
    `from_address` String COMMENT 'The transaction from address' CODEC(ZSTD(1)),
    `to_address` Nullable(String) COMMENT 'The transaction to address. Null for a contract creation' CODEC(ZSTD(1)),
    `value` UInt256 COMMENT 'The transaction value in wei' CODEC(ZSTD(1)),
    `gas_limit` UInt64 COMMENT 'The transaction gas limit' CODEC(ZSTD(1)),
    `gas_price` UInt128 COMMENT 'The transaction gas price' CODEC(ZSTD(1)),
    `transaction_type` UInt8 COMMENT 'The transaction type' CODEC(ZSTD(1)),
    `n_input_bytes` UInt32 COMMENT 'The size of the transaction input in bytes' CODEC(ZSTD(1)),
    `blob_count` UInt32 COMMENT 'The number of blobs the transaction carries (EIP-4844)' CODEC(ZSTD(1)),
    `success` Nullable(Bool) COMMENT 'Whether the transaction succeeded in this block. Null when no collector''s node served the block''s receipts' CODEC(ZSTD(1)),
    `gas_used` Nullable(UInt64) COMMENT 'The gas the transaction used in this block. Null when no collector''s node served the block''s receipts' CODEC(ZSTD(1)),
    `effective_gas_price` Nullable(UInt64) COMMENT 'The gas price the transaction paid in this block. Null when no collector''s node served it' CODEC(ZSTD(1)),
    `contract_address` Nullable(FixedString(42)) COMMENT 'The address the transaction created. Null on a transaction that created none, or when no collector''s node served the block''s receipts' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(block_date_time)
ORDER BY (block_number, block_hash, transaction_hash)
COMMENT 'Transactions of the execution blocks seen at chain head, one row per transaction and block hash, including blocks later orphaned. A transaction in two competing blocks has a row for each, with that block''s outcome';

CREATE TABLE fct_execution_transaction_head ON CLUSTER '{cluster}' AS fct_execution_transaction_head_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_execution_transaction_head_local,
    cityHash64(block_number, block_hash)
);
