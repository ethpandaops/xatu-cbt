CREATE TABLE fct_transaction_failure_hourly_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `hour_start_date_time` DateTime COMMENT 'The hour (UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_count` UInt64 COMMENT 'Canonical transactions' CODEC(ZSTD(1)),
    `failed_count` UInt64 COMMENT 'Failed transactions' CODEC(ZSTD(1)),
    `out_of_gas_count` UInt64 COMMENT 'Failed transactions that used at least 98% of the gas they could spend, as in fct_transaction_out_of_gas_by_address_daily' CODEC(ZSTD(1)),
    `gas_limit_21000_count` UInt64 COMMENT 'Transactions with a gas limit of exactly 21,000' CODEC(ZSTD(1)),
    `gas_limit_21000_failed_count` UInt64 COMMENT 'Transactions with a gas limit of exactly 21,000 that failed' CODEC(ZSTD(1)),
    `failed_rate` Float64 COMMENT 'failed_count / transaction_count' CODEC(ZSTD(1)),
    `out_of_gas_rate` Float64 COMMENT 'out_of_gas_count / transaction_count' CODEC(ZSTD(1)),
    `gas_limit_21000_failed_rate` Float64 COMMENT 'gas_limit_21000_failed_count / gas_limit_21000_count' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(hour_start_date_time)
ORDER BY (hour_start_date_time)
COMMENT 'Hourly failed and out-of-gas transactions across the network, with the 21,000-gas transfers';

CREATE TABLE fct_transaction_failure_hourly ON CLUSTER '{cluster}'
AS fct_transaction_failure_hourly_local
ENGINE = Distributed('{cluster}', currentDatabase(), fct_transaction_failure_hourly_local, cityHash64(hour_start_date_time));

CREATE TABLE fct_block_access_list_hourly_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `hour_start_date_time` DateTime COMMENT 'The hour (UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `block_count` UInt32 COMMENT 'Blocks with a block access list' CODEC(ZSTD(1)),
    `transaction_count` UInt64 COMMENT 'Transactions in those blocks' CODEC(ZSTD(1)),
    `avg_bal_items` UInt64 COMMENT 'Average addresses plus storage keys per BAL' CODEC(ZSTD(1)),
    `p50_bal_items` UInt64 COMMENT 'Median addresses plus storage keys per BAL' CODEC(ZSTD(1)),
    `p95_bal_items` UInt64 COMMENT '95th percentile of addresses plus storage keys per BAL' CODEC(ZSTD(1)),
    `max_bal_items` UInt32 COMMENT 'Largest BAL in addresses plus storage keys' CODEC(ZSTD(1)),
    `max_bal_item_limit_used` Float64 COMMENT 'Highest share of the gas_limit / 2000 item cap a block used' CODEC(ZSTD(1)),
    `avg_account_count` UInt64 COMMENT 'Average addresses per BAL' CODEC(ZSTD(1)),
    `avg_storage_slot_changed_count` UInt64 COMMENT 'Average changed storage slots per BAL' CODEC(ZSTD(1)),
    `avg_storage_read_count` UInt64 COMMENT 'Average read-only storage slots per BAL' CODEC(ZSTD(1)),
    `avg_independent_transaction_share` Float64 COMMENT 'Average share of transactions with no write-write conflict with an earlier one' CODEC(ZSTD(1)),
    `p50_independent_transaction_share` Float64 COMMENT 'Median share of transactions with no write-write conflict with an earlier one' CODEC(ZSTD(1)),
    `p05_independent_transaction_share` Float64 COMMENT '5th percentile share of transactions with no write-write conflict with an earlier one' CODEC(ZSTD(1)),
    `p50_cross_sender_independent_transaction_share` Float64 COMMENT 'Median share of transactions with no write-write conflict with an earlier one, own-sender nonce and balance writes left out' CODEC(ZSTD(1)),
    `p50_critical_path_share` Float64 COMMENT 'Median share of block execution gas taken by the largest transaction' CODEC(ZSTD(1)),
    `p95_critical_path_share` Float64 COMMENT '95th percentile share of block execution gas taken by the largest transaction' CODEC(ZSTD(1)),
    `max_hottest_key_writer_count` UInt32 COMMENT 'Most transactions of one block that wrote the same key' CODEC(ZSTD(1)),
    `max_hottest_storage_key_writer_count` UInt32 COMMENT 'Most transactions of one block that wrote the same storage slot' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(hour_start_date_time)
ORDER BY (hour_start_date_time)
COMMENT 'Hourly EIP-7928 block access list size against its cap, write conflicts and the critical path';

CREATE TABLE fct_block_access_list_hourly ON CLUSTER '{cluster}'
AS fct_block_access_list_hourly_local
ENGINE = Distributed('{cluster}', currentDatabase(), fct_block_access_list_hourly_local, cityHash64(hour_start_date_time));

CREATE TABLE fct_builder_performance_hourly_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `hour_start_date_time` DateTime COMMENT 'The hour (UTC)' CODEC(DoubleDelta, ZSTD(1)),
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
) PARTITION BY toStartOfMonth(hour_start_date_time)
ORDER BY (hour_start_date_time, is_self_build, builder_index)
COMMENT 'Gloas (ePBS): per hour and builder, blocks won, payloads delivered and bids paid';

CREATE TABLE fct_builder_performance_hourly ON CLUSTER '{cluster}'
AS fct_builder_performance_hourly_local
ENGINE = Distributed('{cluster}', currentDatabase(), fct_builder_performance_hourly_local, cityHash64(hour_start_date_time, builder_index));

CREATE TABLE fct_builder_registry_hourly_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `hour_start_date_time` DateTime COMMENT 'The hour (UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `snapshot_epoch` UInt32 COMMENT 'The first builder registry snapshot after the hour, the registry at its end' CODEC(ZSTD(1)),
    `builder_count` UInt32 COMMENT 'Builders in the registry' CODEC(ZSTD(1)),
    `active_builder_count` UInt32 COMMENT 'Active builders' CODEC(ZSTD(1)),
    `new_builder_count` UInt32 COMMENT 'Builders in the snapshot whose deposit epoch starts in the hour' CODEC(ZSTD(1)),
    `total_balance` UInt64 COMMENT 'Builder balances, in Gwei' CODEC(ZSTD(1)),
    `active_balance` UInt64 COMMENT 'Active builder balances, in Gwei' CODEC(ZSTD(1)),
    `deposit_count` UInt32 COMMENT 'EIP-8282 builder deposits, top-ups included, applied by the hour''s blocks' CODEC(ZSTD(1)),
    `deposit_amount` UInt64 COMMENT 'Builder deposit amounts, in Gwei' CODEC(ZSTD(1)),
    `exit_request_count` UInt32 COMMENT 'EIP-8282 builder exit requests applied by the hour''s blocks' CODEC(ZSTD(1)),
    `blocks_won` UInt32 COMMENT 'Canonical blocks won by a builder, self-builds left out' CODEC(ZSTD(1)),
    `winning_builder_count` UInt32 COMMENT 'Distinct builders that won a block' CODEC(ZSTD(1)),
    `won_bid_value` UInt128 COMMENT 'Sum of the winning builder bids, in wei' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(hour_start_date_time)
ORDER BY (hour_start_date_time)
COMMENT 'Gloas (ePBS): hourly builder registry, builder deposits and exits, and bids won';

CREATE TABLE fct_builder_registry_hourly ON CLUSTER '{cluster}'
AS fct_builder_registry_hourly_local
ENGINE = Distributed('{cluster}', currentDatabase(), fct_builder_registry_hourly_local, cityHash64(hour_start_date_time));

-- fct_builder_registry_daily now takes the first builder snapshot after the day, as the hourly model does, so a
-- builder deposited in the day's last epoch is counted. Comments live on both the _local and the Distributed table.

ALTER TABLE fct_builder_registry_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `snapshot_epoch` 'The first builder registry snapshot after the day, the registry at its end';

ALTER TABLE fct_builder_registry_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `snapshot_epoch` 'The first builder registry snapshot after the day, the registry at its end';
