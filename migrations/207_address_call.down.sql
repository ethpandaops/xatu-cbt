-- ============================================================================
-- Rollback: Drop all tables created in migration 207
-- ============================================================================
DROP TABLE IF EXISTS fct_address_call_by_caller_daily ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_address_call_by_caller_daily_local ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_address_call_daily ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_address_call_daily_local ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS int_block_precompile_call ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS int_block_precompile_call_local ON CLUSTER '{cluster}';
