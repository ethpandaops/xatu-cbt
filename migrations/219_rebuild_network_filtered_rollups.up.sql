-- The transaction, TPS and gas-limit signalling rollups read their raw tables without a network filter, so each
-- network's rows counted other networks' transactions and validator registrations. Reset their CBT positions so they
-- rebuild from the first block or registration, oldest first, which their cumulative and moving-average columns need.
-- Their tables keep the old rows until the rebuild rewrites each day and hour in place.
ALTER TABLE admin_cbt_incremental_local ON CLUSTER '{cluster}'
DELETE WHERE `table` IN (
    'fct_execution_transactions_daily',
    'fct_execution_transactions_hourly',
    'fct_execution_tps_daily',
    'fct_execution_gas_limit_signalling_daily',
    'fct_execution_gas_limit_signalling_hourly'
) SETTINGS mutations_sync = 2;
