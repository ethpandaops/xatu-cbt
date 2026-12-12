-- fct_builder_registry_hourly's first range started on the hour of the first builder snapshot, which closes the hour
-- before it, so that hour (Sepolia's fork hour) was never written. Reset its CBT positions so it rebuilds with ranges
-- that start an epoch earlier.
ALTER TABLE admin_cbt_incremental_local ON CLUSTER '{cluster}'
DELETE WHERE `table` = 'fct_builder_registry_hourly' SETTINGS mutations_sync = 2;
