CREATE TABLE int_block_gas_dimension_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt64 COMMENT 'The block number' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime64(3) COMMENT 'The block timestamp' CODEC(DoubleDelta, ZSTD(1)),
    `gas_limit` UInt64 COMMENT 'The block gas limit' CODEC(ZSTD(1)),
    `gas_used` UInt64 COMMENT 'The block header gas_used, max(execution gas, state gas) after EIP-8037' CODEC(ZSTD(1)),
    `transaction_count` UInt32 COMMENT 'Transactions with a row in canonical_execution_transaction_gas' CODEC(ZSTD(1)),
    `split_transaction_count` UInt32 COMMENT 'Transactions that reported both EIP-8037 dimensions' CODEC(ZSTD(1)),
    `execution_gas_used` UInt64 COMMENT 'Sum of the transactions'' execution dimension, before refunds' CODEC(ZSTD(1)),
    `state_gas_used` UInt64 COMMENT 'Sum of the transactions'' state dimension, net of state refunds' CODEC(ZSTD(1)),
    `execution_gas_refund` UInt64 COMMENT 'Sum of the transactions'' execution gas refunds' CODEC(ZSTD(1)),
    `receipt_gas_used` UInt64 COMMENT 'Sum of the gas the receipts charged, which is neither dimension' CODEC(ZSTD(1)),
    `max_transaction_state_gas_used` UInt64 COMMENT 'Largest state dimension of one transaction' CODEC(ZSTD(1)),
    `bottleneck` LowCardinality(String) COMMENT 'The dimension that set gas_used: execution or state, none when no transaction reported a split',
    `split_complete` Bool COMMENT 'Every transaction of the block reported both dimensions' CODEC(ZSTD(1)),
    `header_reconciles` Bool COMMENT 'The split is complete and gas_used = max(execution gas, state gas)' CODEC(ZSTD(1)),
    `execution_target_utilisation` Float64 COMMENT 'Execution gas / (gas_limit / 2), 1 being at the gas target' CODEC(ZSTD(1)),
    `state_target_utilisation` Float64 COMMENT 'State gas / (gas_limit / 2), 1 being at the gas target' CODEC(ZSTD(1)),
    `state_bytes` UInt64 COMMENT 'New state bytes the block paid for: state gas / 1530, the EIP-8037 cost per state byte' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 201600)
ORDER BY (block_number)
COMMENT 'Per-block EIP-8037 split of gas into the execution and the state dimension, from canonical_execution_transaction_gas';

CREATE TABLE int_block_gas_dimension ON CLUSTER '{cluster}'
AS int_block_gas_dimension_local
ENGINE = Distributed('{cluster}', currentDatabase(), int_block_gas_dimension_local, cityHash64(block_number));

CREATE TABLE fct_execution_gas_dimension_hourly_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `hour_start_date_time` DateTime COMMENT 'The hour (UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `block_count` UInt32 COMMENT 'Blocks in the period' CODEC(ZSTD(1)),
    `no_split_block_count` UInt32 COMMENT 'Blocks whose transactions reported no EIP-8037 gas split, left out of the figures below' CODEC(ZSTD(1)),
    `state_bottleneck_block_count` UInt32 COMMENT 'Blocks whose state gas exceeded their execution gas, so state set gas_used and the base fee' CODEC(ZSTD(1)),
    `incomplete_split_block_count` UInt32 COMMENT 'Blocks where some transactions had no gas split, so their sums are short' CODEC(ZSTD(1)),
    `unreconciled_block_count` UInt32 COMMENT 'Blocks with a complete split whose gas_used is not max(execution gas, state gas)' CODEC(ZSTD(1)),
    `avg_gas_limit` UInt64 COMMENT 'Average block gas limit' CODEC(ZSTD(1)),
    `gas_used` UInt64 COMMENT 'Sum of the split blocks'' gas_used, max(execution gas, state gas) per block' CODEC(ZSTD(1)),
    `execution_gas_used` UInt64 COMMENT 'Sum of the execution dimension over the blocks, before refunds' CODEC(ZSTD(1)),
    `state_gas_used` UInt64 COMMENT 'Sum of the state dimension over the blocks' CODEC(ZSTD(1)),
    `avg_execution_target_utilisation` Float64 COMMENT 'Average of execution gas / (gas_limit / 2) per block, 1 being at the gas target' CODEC(ZSTD(1)),
    `p50_execution_target_utilisation` Float64 COMMENT 'Median of execution gas / (gas_limit / 2) per block' CODEC(ZSTD(1)),
    `p95_execution_target_utilisation` Float64 COMMENT '95th percentile of execution gas / (gas_limit / 2) per block' CODEC(ZSTD(1)),
    `avg_state_target_utilisation` Float64 COMMENT 'Average of state gas / (gas_limit / 2) per block, 1 being at the gas target' CODEC(ZSTD(1)),
    `p50_state_target_utilisation` Float64 COMMENT 'Median of state gas / (gas_limit / 2) per block' CODEC(ZSTD(1)),
    `p95_state_target_utilisation` Float64 COMMENT '95th percentile of state gas / (gas_limit / 2) per block' CODEC(ZSTD(1)),
    `state_bytes` UInt64 COMMENT 'New state bytes the split blocks paid for: state gas / 1530, the EIP-8037 cost per state byte' CODEC(ZSTD(1)),
    `annualised_state_bytes` UInt64 COMMENT 'state_bytes scaled to all the hour''s blocks, x 24 x 365: the yearly state growth at this hour''s rate' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(hour_start_date_time)
ORDER BY (hour_start_date_time)
COMMENT 'Hourly EIP-8037 execution and state gas against the gas target, and the state bytes paid for';

CREATE TABLE fct_execution_gas_dimension_hourly ON CLUSTER '{cluster}'
AS fct_execution_gas_dimension_hourly_local
ENGINE = Distributed('{cluster}', currentDatabase(), fct_execution_gas_dimension_hourly_local, cityHash64(hour_start_date_time));

CREATE TABLE fct_execution_gas_dimension_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `block_count` UInt32 COMMENT 'Blocks in the period' CODEC(ZSTD(1)),
    `no_split_block_count` UInt32 COMMENT 'Blocks whose transactions reported no EIP-8037 gas split, left out of the figures below' CODEC(ZSTD(1)),
    `state_bottleneck_block_count` UInt32 COMMENT 'Blocks whose state gas exceeded their execution gas, so state set gas_used and the base fee' CODEC(ZSTD(1)),
    `incomplete_split_block_count` UInt32 COMMENT 'Blocks where some transactions had no gas split, so their sums are short' CODEC(ZSTD(1)),
    `unreconciled_block_count` UInt32 COMMENT 'Blocks with a complete split whose gas_used is not max(execution gas, state gas)' CODEC(ZSTD(1)),
    `avg_gas_limit` UInt64 COMMENT 'Average block gas limit' CODEC(ZSTD(1)),
    `gas_used` UInt64 COMMENT 'Sum of the split blocks'' gas_used, max(execution gas, state gas) per block' CODEC(ZSTD(1)),
    `execution_gas_used` UInt64 COMMENT 'Sum of the execution dimension over the blocks, before refunds' CODEC(ZSTD(1)),
    `state_gas_used` UInt64 COMMENT 'Sum of the state dimension over the blocks' CODEC(ZSTD(1)),
    `avg_execution_target_utilisation` Float64 COMMENT 'Average of execution gas / (gas_limit / 2) per block, 1 being at the gas target' CODEC(ZSTD(1)),
    `p50_execution_target_utilisation` Float64 COMMENT 'Median of execution gas / (gas_limit / 2) per block' CODEC(ZSTD(1)),
    `p95_execution_target_utilisation` Float64 COMMENT '95th percentile of execution gas / (gas_limit / 2) per block' CODEC(ZSTD(1)),
    `avg_state_target_utilisation` Float64 COMMENT 'Average of state gas / (gas_limit / 2) per block, 1 being at the gas target' CODEC(ZSTD(1)),
    `p50_state_target_utilisation` Float64 COMMENT 'Median of state gas / (gas_limit / 2) per block' CODEC(ZSTD(1)),
    `p95_state_target_utilisation` Float64 COMMENT '95th percentile of state gas / (gas_limit / 2) per block' CODEC(ZSTD(1)),
    `state_bytes` UInt64 COMMENT 'New state bytes the split blocks paid for: state gas / 1530, the EIP-8037 cost per state byte' CODEC(ZSTD(1)),
    `annualised_state_bytes` UInt64 COMMENT 'state_bytes scaled to all the day''s blocks, x 365: the yearly state growth at this day''s rate. EIP-8037 derived its cost per state byte for 120 GiB a year' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date)
COMMENT 'Daily EIP-8037 execution and state gas against the gas target, and the state growth paid for against the 120 GiB a year target';

CREATE TABLE fct_execution_gas_dimension_daily ON CLUSTER '{cluster}'
AS fct_execution_gas_dimension_daily_local
ENGINE = Distributed('{cluster}', currentDatabase(), fct_execution_gas_dimension_daily_local, cityHash64(day_start_date));
