ALTER TABLE fct_builder_registry_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `snapshot_epoch` 'The day''s last builder registry snapshot';

ALTER TABLE fct_builder_registry_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `snapshot_epoch` 'The day''s last builder registry snapshot';

DROP TABLE IF EXISTS fct_transaction_failure_hourly ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_transaction_failure_hourly_local ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_block_access_list_hourly ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_block_access_list_hourly_local ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_builder_performance_hourly ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_builder_performance_hourly_local ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_builder_registry_hourly ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_builder_registry_hourly_local ON CLUSTER '{cluster}';
