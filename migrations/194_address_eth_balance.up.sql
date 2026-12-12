-- ============================================================================
-- Migration 194: Current ETH balance per address
-- ============================================================================
-- Adds:
--   1. int_address_eth_balance_last_diff - each address's balance after its last
--      transaction that changed it, with that block's timestamp. The row with the
--      highest block_number wins.
--   2. int_address_eth_withdrawal_by_slot - ETH credited to each address by
--      beacon withdrawals per slot, which balance diffs leave out.
--   3. fct_address_eth_balance - current balance of every address holding at
--      least 10 ETH, recomputed hourly from the two tables above.
-- All three shard by address, so each address's rows sit on one shard and FINAL
-- deduplicates them correctly.
-- ============================================================================

CREATE TABLE int_address_eth_balance_last_diff_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `address` String COMMENT 'Address, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the last transaction that changed the balance' CODEC(ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of that block' CODEC(ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of that transaction in the block' CODEC(ZSTD(1)),
    `balance` UInt256 COMMENT 'Balance in wei after that transaction' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `block_number`
) ORDER BY (address)
COMMENT 'ETH balance of every address after the last transaction that changed it. Excludes withdrawals, genesis allocations, pre-merge block rewards and the DAO fork';

CREATE TABLE int_address_eth_balance_last_diff ON CLUSTER '{cluster}' AS int_address_eth_balance_last_diff_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_address_eth_balance_last_diff_local,
    cityHash64(address)
);

CREATE TABLE int_address_eth_withdrawal_by_slot_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `slot` UInt32 COMMENT 'Slot whose block applied the withdrawals' CODEC(DoubleDelta, ZSTD(1)),
    `slot_start_date_time` DateTime COMMENT 'Start of the slot, the timestamp of the execution block that credited the withdrawals' CODEC(DoubleDelta, ZSTD(1)),
    `address` String COMMENT 'Withdrawal address, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `withdrawal_count` UInt32 COMMENT 'Number of withdrawals to the address in the slot' CODEC(ZSTD(1)),
    `amount` UInt256 COMMENT 'ETH credited in wei' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(slot_start_date_time)
ORDER BY (address, slot_start_date_time)
COMMENT 'ETH credited to each address by beacon withdrawals, per slot';

CREATE TABLE int_address_eth_withdrawal_by_slot ON CLUSTER '{cluster}' AS int_address_eth_withdrawal_by_slot_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_address_eth_withdrawal_by_slot_local,
    cityHash64(address)
);

CREATE TABLE fct_address_eth_balance_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `as_of_block_number` UInt32 COMMENT 'Block the balance is as of' CODEC(DoubleDelta, ZSTD(1)),
    `address` String COMMENT 'Address, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `last_diff_block_number` UInt32 COMMENT 'Block of the last transaction that changed the balance, 0 if none' CODEC(ZSTD(1)),
    `balance` UInt256 COMMENT 'Balance in wei, including withdrawals' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) ORDER BY (address)
COMMENT 'Current ETH balance of every address holding at least 10 ETH, recomputed hourly. Addresses that fell below 10 ETH keep a row with their new balance. Misses genesis allocations and pre-merge block rewards for addresses that have not transacted since';

CREATE TABLE fct_address_eth_balance ON CLUSTER '{cluster}' AS fct_address_eth_balance_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_address_eth_balance_local,
    cityHash64(address)
);
