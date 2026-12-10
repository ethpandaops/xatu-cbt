-- Restore the receipt-gas comments from migration 200.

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
