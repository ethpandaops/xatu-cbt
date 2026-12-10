-- critical_path_share and the columns built on it count the EIP-8037 execution gas of each transaction
-- instead of its receipt gas, which includes state gas.
--
-- Comments live on both the _local and the Distributed table, so both are
-- updated. The Distributed table copies the column definitions at creation
-- time and does not inherit later changes to the local one.

ALTER TABLE int_block_access_list_parallelism_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `max_transaction_gas_used` 'Execution gas the largest transaction used, its receipt gas when its trace reported no EIP-8037 split';

ALTER TABLE int_block_access_list_parallelism ON CLUSTER '{cluster}'
    COMMENT COLUMN `max_transaction_gas_used` 'Execution gas the largest transaction used, its receipt gas when its trace reported no EIP-8037 split';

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
