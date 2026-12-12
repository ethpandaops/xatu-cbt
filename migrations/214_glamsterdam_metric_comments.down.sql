-- Restore the comments from migrations 197 and 200.

ALTER TABLE int_block_access_list_parallelism_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `max_transaction_gas_used` 'Gas the largest transaction used';

ALTER TABLE int_block_access_list_parallelism ON CLUSTER '{cluster}'
    COMMENT COLUMN `max_transaction_gas_used` 'Gas the largest transaction used';

ALTER TABLE int_block_access_list_parallelism_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `critical_path_share` 'Largest transaction''s share of the transactions'' gas, so 1 / critical_path_share caps parallel speedup';

ALTER TABLE int_block_access_list_parallelism ON CLUSTER '{cluster}'
    COMMENT COLUMN `critical_path_share` 'Largest transaction''s share of the transactions'' gas, so 1 / critical_path_share caps parallel speedup';

ALTER TABLE fct_block_access_list_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `p50_critical_path_share` 'Median share of block gas taken by the largest transaction';

ALTER TABLE fct_block_access_list_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `p50_critical_path_share` 'Median share of block gas taken by the largest transaction';

ALTER TABLE fct_block_access_list_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `p95_critical_path_share` '95th percentile share of block gas taken by the largest transaction';

ALTER TABLE fct_block_access_list_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `p95_critical_path_share` '95th percentile share of block gas taken by the largest transaction';

ALTER TABLE fct_execution_gas_dimension_hourly_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `no_split_block_count` 'Blocks whose transactions reported no EIP-8037 gas split, left out of the figures below';

ALTER TABLE fct_execution_gas_dimension_hourly ON CLUSTER '{cluster}'
    COMMENT COLUMN `no_split_block_count` 'Blocks whose transactions reported no EIP-8037 gas split, left out of the figures below';

ALTER TABLE fct_execution_gas_dimension_hourly_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `gas_used` 'Sum of the split blocks'' gas_used, max(execution gas, state gas) per block';

ALTER TABLE fct_execution_gas_dimension_hourly ON CLUSTER '{cluster}'
    COMMENT COLUMN `gas_used` 'Sum of the split blocks'' gas_used, max(execution gas, state gas) per block';

ALTER TABLE fct_execution_gas_dimension_hourly_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `annualised_state_bytes` 'state_bytes scaled to all the hour''s blocks, x 24 x 365: the yearly state growth at this hour''s rate';

ALTER TABLE fct_execution_gas_dimension_hourly ON CLUSTER '{cluster}'
    COMMENT COLUMN `annualised_state_bytes` 'state_bytes scaled to all the hour''s blocks, x 24 x 365: the yearly state growth at this hour''s rate';

ALTER TABLE fct_execution_gas_dimension_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `no_split_block_count` 'Blocks whose transactions reported no EIP-8037 gas split, left out of the figures below';

ALTER TABLE fct_execution_gas_dimension_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `no_split_block_count` 'Blocks whose transactions reported no EIP-8037 gas split, left out of the figures below';

ALTER TABLE fct_execution_gas_dimension_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `gas_used` 'Sum of the split blocks'' gas_used, max(execution gas, state gas) per block';

ALTER TABLE fct_execution_gas_dimension_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `gas_used` 'Sum of the split blocks'' gas_used, max(execution gas, state gas) per block';

ALTER TABLE fct_execution_gas_dimension_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `annualised_state_bytes` 'state_bytes scaled to all the day''s blocks, x 365: the yearly state growth at this day''s rate. EIP-8037 derived its cost per state byte for 120 GiB a year';

ALTER TABLE fct_execution_gas_dimension_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `annualised_state_bytes` 'state_bytes scaled to all the day''s blocks, x 365: the yearly state growth at this day''s rate. EIP-8037 derived its cost per state byte for 120 GiB a year';
