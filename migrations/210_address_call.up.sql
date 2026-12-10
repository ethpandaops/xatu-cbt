-- ============================================================================
-- Migration 210: Who calls an address, and which contracts call precompiles
-- ============================================================================
-- Adds:
--   1. int_block_precompile_call - calls to precompiles per block, precompile,
--      execution context and calling code, internal calls included.
--   2. fct_address_call_daily - calls to every address per day and call type.
--   3. fct_address_call_by_caller_daily - the same per caller.
-- The daily tables shard by address, so each address's rows sit on one shard.
-- ============================================================================

CREATE TABLE int_block_precompile_call_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt64 COMMENT 'The block number' CODEC(DoubleDelta, ZSTD(1)),
    `precompile_address` LowCardinality(String) COMMENT 'The precompile called, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `caller_address` String COMMENT 'The execution context that made the call: the first frame up the call tree not entered by DELEGATECALL or CALLCODE. Empty for calls made by the constructor of a contract-creation transaction that failed' CODEC(ZSTD(1)),
    `code_address` String COMMENT 'The contract whose code made the call, the target of the calling frame. Differs from caller_address under DELEGATECALL. For an EIP-7702 account it is the account, not its delegate. Empty for calls made by the constructor of a contract-creation transaction that failed' CODEC(ZSTD(1)),
    `call_count` UInt32 COMMENT 'Number of calls in the block, failed calls included' CODEC(ZSTD(1)),
    `transaction_count` UInt32 COMMENT 'Number of transactions in the block that made those calls' CODEC(ZSTD(1)),
    `first_transaction_hash` FixedString(66) COMMENT 'The first transaction in the block that made such a call' CODEC(ZSTD(1)),
    `gas` UInt64 COMMENT 'Gas used by the precompile in those calls' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
)
PARTITION BY intDiv(block_number, 201600)
ORDER BY (precompile_address, caller_address, code_address, block_number)
COMMENT 'Calls to precompiles per block, precompile, execution context and calling code, including calls made inside a transaction. On mainnet from block 23,272,871 only: earlier blocks are missing, not zero';

CREATE TABLE int_block_precompile_call ON CLUSTER '{cluster}' AS int_block_precompile_call_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_block_precompile_call_local,
    cityHash64(block_number)
);

CREATE TABLE fct_address_call_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The UTC day' CODEC(DoubleDelta, ZSTD(1)),
    `address` String COMMENT 'The address called, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `call_type` LowCardinality(String) COMMENT 'CALL, STATICCALL, DELEGATECALL or CALLCODE, or empty for the row that counts every call type together. A transaction calling the address directly counts as CALL' CODEC(ZSTD(1)),
    `transaction_count` UInt32 COMMENT 'Number of transactions that called the address this way on the day, at any depth' CODEC(ZSTD(1)),
    `call_count` UInt32 COMMENT 'Number of calls made to the address this way on the day' CODEC(ZSTD(1)),
    `last_block_number` UInt64 COMMENT 'The last block of the day with such a call' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
)
PARTITION BY toStartOfMonth(day_start_date)
ORDER BY (address, day_start_date, call_type)
COMMENT 'Calls to every address per UTC day and call type, at any depth, from execution traces, with an empty call_type row per address and day for all call types together. Calls into a precompile appear only when a transaction is sent straight to it or a call carries value';

CREATE TABLE fct_address_call_daily ON CLUSTER '{cluster}' AS fct_address_call_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_address_call_daily_local,
    cityHash64(address)
);

CREATE TABLE fct_address_call_by_caller_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The UTC day' CODEC(DoubleDelta, ZSTD(1)),
    `address` String COMMENT 'The address called, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `caller_address` String COMMENT 'The execution context that made the call (the transaction sender for a direct call), lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `call_type` LowCardinality(String) COMMENT 'CALL, STATICCALL, DELEGATECALL or CALLCODE. A transaction calling the address directly counts as CALL' CODEC(ZSTD(1)),
    `transaction_count` UInt32 COMMENT 'Number of transactions in which the caller called the address this way on the day' CODEC(ZSTD(1)),
    `call_count` UInt32 COMMENT 'Number of such calls on the day' CODEC(ZSTD(1)),
    `last_block_number` UInt64 COMMENT 'The last block of the day with such a call' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
)
PARTITION BY toStartOfMonth(day_start_date)
ORDER BY (address, day_start_date, caller_address, call_type)
COMMENT 'Calls to every address per UTC day, caller and call type, at any depth, from execution traces. Calls into a precompile appear only when a transaction is sent straight to it or a call carries value';

CREATE TABLE fct_address_call_by_caller_daily ON CLUSTER '{cluster}' AS fct_address_call_by_caller_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_address_call_by_caller_daily_local,
    cityHash64(address)
);
