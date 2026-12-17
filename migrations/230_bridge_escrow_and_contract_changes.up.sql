CREATE TABLE fct_bridge_escrow_balance_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `chain` LowCardinality(String) COMMENT 'Chain the contract bridges to, from dim_bridge_contract. A contract serving several chains carries its whole balance here, with the others in shared_with, because L1 does not split it between them' CODEC(ZSTD(1)),
    `role` LowCardinality(String) COMMENT 'Role of the contract, from dim_bridge_contract' CODEC(ZSTD(1)),
    `address` String COMMENT 'Bridge contract holding the balance, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `token_address` String COMMENT 'ERC-20 token contract, lowercase 0x-prefixed, or empty for ETH' CODEC(ZSTD(1)),
    `balance` Int256 COMMENT 'Balance at the end of the day in the smallest unit. ETH comes from balance diffs. Tokens are the sum of Transfer events in and out, so they drift from balanceOf for tokens that move balances without Transfer events or emit Transfer events without moving them, such as rebasing, upgraded or spam tokens, which can also turn negative' CODEC(ZSTD(1)),
    `inflow` UInt256 COMMENT 'Amount that came in during the day: the net change of each transaction that raised an ETH balance, or the sum of token transfers in. Includes funds moved in from a retired contract when custody migrates' CODEC(ZSTD(1)),
    `outflow` UInt256 COMMENT 'Amount that went out during the day: the net change of each transaction that lowered an ETH balance, or the sum of token transfers out' CODEC(ZSTD(1)),
    `transfer_count` UInt32 COMMENT 'ETH balance changes or token transfers in and out during the day' CODEC(ZSTD(1)),
    `is_custody` Bool COMMENT 'Whether dim_bridge_contract has the contract holding bridged ETH, or bridged tokens, at the last block of the day. It describes the contract, so every token at a token bridge counts, spam included' CODEC(ZSTD(1)),
    `shared_with` Array(LowCardinality(String)) COMMENT 'Other chains whose funds the contract holds, from dim_bridge_contract' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (address, token_address, day_start_date)
COMMENT 'ETH and ERC-20 balances of the contracts in dim_bridge_contract that hold bridged funds: one row per contract, asset and day while the balance is not zero or moved that day. Filter on is_custody for bridged totals';

CREATE TABLE fct_bridge_escrow_balance_daily ON CLUSTER '{cluster}' AS fct_bridge_escrow_balance_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_bridge_escrow_balance_daily_local,
    cityHash64(address, token_address)
);

CREATE TABLE int_op_contract_change_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the event' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of its transaction in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the event in the block' CODEC(ZSTD(1)),
    `chain` LowCardinality(String) COMMENT 'Chain the contract bridges to, from dim_bridge_contract' CODEC(ZSTD(1)),
    `role` LowCardinality(String) COMMENT 'Role of the contract, from dim_bridge_contract' CODEC(ZSTD(1)),
    `address` String COMMENT 'Contract that emitted the event, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `event_name` LowCardinality(String) COMMENT 'Event name in snake case, such as upgraded, ownership_transferred, paused or config_update' CODEC(ZSTD(1)),
    `change_type` LowCardinality(String) COMMENT 'upgrade, admin, role, pause, initialize, config or custody' CODEC(ZSTD(1)),
    `new_address` String COMMENT 'Address the event sets or names, such as the new implementation, owner, account, inbox, gateway or lockbox, or empty' CODEC(ZSTD(1)),
    `previous_address` String COMMENT 'Address the event replaces or removes, or empty' CODEC(ZSTD(1)),
    `topic0` String COMMENT 'Event signature hash' CODEC(ZSTD(1)),
    `topic1` String COMMENT 'First indexed argument, or empty' CODEC(ZSTD(1)),
    `topic2` String COMMENT 'Second indexed argument, or empty' CODEC(ZSTD(1)),
    `topic3` String COMMENT 'Third indexed argument, or empty' CODEC(ZSTD(1)),
    `data` String COMMENT 'ABI-encoded non-indexed arguments' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (chain, block_number, transaction_hash, log_index)
COMMENT 'Upgrade, admin, role, pause, configuration and custody migration events of the OP Stack contracts in dim_bridge_contract, one row per event. int_bridge_contract_implementation has one row per proxy implementation or admin change, without the intermediate steps of an upgrade';

CREATE TABLE int_op_contract_change ON CLUSTER '{cluster}' AS int_op_contract_change_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_op_contract_change_local,
    cityHash64(chain, block_number)
);

CREATE TABLE int_bridge_contract_implementation_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the write' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of its transaction in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that changed the slot' CODEC(ZSTD(1)),
    `chain` LowCardinality(String) COMMENT 'Chain the contract bridges to, from dim_bridge_contract' CODEC(ZSTD(1)),
    `role` LowCardinality(String) COMMENT 'Role of the contract, from dim_bridge_contract' CODEC(ZSTD(1)),
    `address` String COMMENT 'Proxy whose slot changed, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `slot_name` LowCardinality(String) COMMENT 'EIP-1967 slot: implementation, admin or secondary_implementation' CODEC(ZSTD(1)),
    `previous_address` String COMMENT 'Address in the slot before the transaction, the zero address if unset' CODEC(ZSTD(1)),
    `new_address` String COMMENT 'Address in the slot after the transaction' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) ORDER BY (address, slot_name, block_number, transaction_hash)
COMMENT 'Implementation and admin changes of the proxies in dim_bridge_contract, from their EIP-1967 storage slots';

CREATE TABLE int_bridge_contract_implementation ON CLUSTER '{cluster}' AS int_bridge_contract_implementation_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_bridge_contract_implementation_local,
    cityHash64(address)
);
