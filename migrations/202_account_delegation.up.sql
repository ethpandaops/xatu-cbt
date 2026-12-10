CREATE TABLE int_transaction_authorization_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt64 COMMENT 'The block number' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'The transaction index in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'The transaction hash' CODEC(ZSTD(1)),
    `authorization_index` UInt32 COMMENT 'The authorisation''s position in the transaction''s list' CODEC(ZSTD(1)),
    `authority` String COMMENT 'The account the authorisation delegates, lower-case hex' CODEC(ZSTD(1)),
    `delegate` String COMMENT 'The contract the account delegates to, lower-case hex, the zero address to clear' CODEC(ZSTD(1)),
    `chain_id` UInt256 COMMENT 'The authorisation''s chain id, 0 for any chain' CODEC(ZSTD(1)),
    `nonce` UInt64 COMMENT 'The authority nonce the authorisation is valid for' CODEC(ZSTD(1)),
    `is_clear` Bool COMMENT 'The authorisation clears the delegation' CODEC(ZSTD(1)),
    `transaction_success` Bool COMMENT 'The transaction succeeded' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 201600)
ORDER BY (block_number, transaction_hash, authorization_index)
COMMENT 'One row per EIP-7702 authorisation signed into a type-4 transaction';

CREATE TABLE int_transaction_authorization ON CLUSTER '{cluster}'
AS int_transaction_authorization_local
ENGINE = Distributed('{cluster}', currentDatabase(), int_transaction_authorization_local, cityHash64(block_number, transaction_hash));

CREATE TABLE int_account_delegation_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt64 COMMENT 'The block number' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'The transaction index in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'The transaction hash' CODEC(ZSTD(1)),
    `authority` String COMMENT 'The delegating account, lower-case hex' CODEC(ZSTD(1)),
    `change` LowCardinality(String) COMMENT 'set, replace or clear',
    `delegate` Nullable(String) COMMENT 'The contract the account delegates to after the transaction, NULL after a clear' CODEC(ZSTD(1)),
    `previous_delegate` Nullable(String) COMMENT 'The contract the account delegated to before the transaction, NULL after a set' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 201600)
ORDER BY (block_number, transaction_hash, authority)
COMMENT 'One row per EIP-7702 delegation that took effect: an account''s code set to, replaced with or cleared from a delegation indicator';

CREATE TABLE int_account_delegation ON CLUSTER '{cluster}'
AS int_account_delegation_local
ENGINE = Distributed('{cluster}', currentDatabase(), int_account_delegation_local, cityHash64(block_number, transaction_hash));

CREATE TABLE fct_account_delegation_by_delegate_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `delegate` String COMMENT 'The delegate contract, lower-case hex, the zero address for clears' CODEC(ZSTD(1)),
    `authorization_count` UInt32 COMMENT 'Authorisations signed for the delegate' CODEC(ZSTD(1)),
    `authority_count` UInt32 COMMENT 'Distinct accounts that signed for the delegate' CODEC(ZSTD(1)),
    `transaction_count` UInt32 COMMENT 'Type-4 transactions that carried an authorisation for the delegate' CODEC(ZSTD(1)),
    `delegations_added` UInt32 COMMENT 'Accounts whose code now delegates to the contract, by a set or a replace' CODEC(ZSTD(1)),
    `delegations_removed` UInt32 COMMENT 'Accounts that stopped delegating to the contract, by a replace or a clear' CODEC(ZSTD(1)),
    `delegations_cleared` UInt32 COMMENT 'Accounts that stopped delegating to the contract by clearing their delegation' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, delegate)
COMMENT 'Daily EIP-7702 authorisations signed and delegations taking effect, per delegate contract';

CREATE TABLE fct_account_delegation_by_delegate_daily ON CLUSTER '{cluster}'
AS fct_account_delegation_by_delegate_daily_local
ENGINE = Distributed('{cluster}', currentDatabase(), fct_account_delegation_by_delegate_daily_local, cityHash64(day_start_date, delegate));
