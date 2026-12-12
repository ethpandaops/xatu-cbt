-- critical_path_share and the columns built on it count the EIP-8037 execution gas of each transaction
-- instead of its receipt gas, which includes state gas. The gas dimension facts keep periods with no split
-- block and annualise state bytes from the period's blocks and elapsed time.
--
-- Comments live on both the _local and the Distributed table, so both are
-- updated. The Distributed table copies the column definitions at creation
-- time and does not inherit later changes to the local one.

ALTER TABLE int_block_access_list_parallelism_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `max_transaction_gas_used` 'Execution gas, before refunds, the largest transaction used, its receipt gas when its trace reported no EIP-8037 split';

ALTER TABLE int_block_access_list_parallelism ON CLUSTER '{cluster}'
    COMMENT COLUMN `max_transaction_gas_used` 'Execution gas, before refunds, the largest transaction used, its receipt gas when its trace reported no EIP-8037 split';

ALTER TABLE int_block_access_list_parallelism_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `critical_path_share` 'Largest transaction''s share of the transactions'' execution gas, so 1 / critical_path_share caps parallel speedup';

ALTER TABLE int_block_access_list_parallelism ON CLUSTER '{cluster}'
    COMMENT COLUMN `critical_path_share` 'Largest transaction''s share of the transactions'' execution gas, so 1 / critical_path_share caps parallel speedup';

ALTER TABLE fct_block_access_list_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `p50_critical_path_share` 'Median share of block execution gas taken by the largest transaction';

ALTER TABLE fct_block_access_list_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `p50_critical_path_share` 'Median share of block execution gas taken by the largest transaction';

ALTER TABLE fct_block_access_list_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `p95_critical_path_share` '95th percentile share of block execution gas taken by the largest transaction';

ALTER TABLE fct_block_access_list_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `p95_critical_path_share` '95th percentile share of block execution gas taken by the largest transaction';

ALTER TABLE fct_execution_gas_dimension_hourly_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `no_split_block_count` 'Blocks whose transactions reported no EIP-8037 gas split. When it equals block_count, the utilisation and state figures are 0 for want of data, not measured zeros';

ALTER TABLE fct_execution_gas_dimension_hourly ON CLUSTER '{cluster}'
    COMMENT COLUMN `no_split_block_count` 'Blocks whose transactions reported no EIP-8037 gas split. When it equals block_count, the utilisation and state figures are 0 for want of data, not measured zeros';

ALTER TABLE fct_execution_gas_dimension_hourly_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `gas_used` 'Sum of the blocks'' gas_used, max(execution gas, state gas) per block once split';

ALTER TABLE fct_execution_gas_dimension_hourly ON CLUSTER '{cluster}'
    COMMENT COLUMN `gas_used` 'Sum of the blocks'' gas_used, max(execution gas, state gas) per block once split';

ALTER TABLE fct_execution_gas_dimension_hourly_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `annualised_state_bytes` 'Average state bytes of a split block x the hour''s blocks x a year over the hour''s elapsed time: the yearly state growth at the split blocks'' rate';

ALTER TABLE fct_execution_gas_dimension_hourly ON CLUSTER '{cluster}'
    COMMENT COLUMN `annualised_state_bytes` 'Average state bytes of a split block x the hour''s blocks x a year over the hour''s elapsed time: the yearly state growth at the split blocks'' rate';

ALTER TABLE fct_execution_gas_dimension_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `no_split_block_count` 'Blocks whose transactions reported no EIP-8037 gas split. When it equals block_count, the utilisation and state figures are 0 for want of data, not measured zeros';

ALTER TABLE fct_execution_gas_dimension_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `no_split_block_count` 'Blocks whose transactions reported no EIP-8037 gas split. When it equals block_count, the utilisation and state figures are 0 for want of data, not measured zeros';

ALTER TABLE fct_execution_gas_dimension_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `gas_used` 'Sum of the blocks'' gas_used, max(execution gas, state gas) per block once split';

ALTER TABLE fct_execution_gas_dimension_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `gas_used` 'Sum of the blocks'' gas_used, max(execution gas, state gas) per block once split';

ALTER TABLE fct_execution_gas_dimension_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `annualised_state_bytes` 'Average state bytes of a split block x the day''s blocks x a year over the day''s elapsed time: the yearly state growth at the split blocks'' rate. EIP-8037 derived its cost per state byte for 120 GiB a year';

ALTER TABLE fct_execution_gas_dimension_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `annualised_state_bytes` 'Average state bytes of a split block x the day''s blocks x a year over the day''s elapsed time: the yearly state growth at the split blocks'' rate. EIP-8037 derived its cost per state byte for 120 GiB a year';
