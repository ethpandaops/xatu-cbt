-- ============================================================================
-- Rollback: Drop all tables created in migration 194
-- ============================================================================
DROP TABLE IF EXISTS fct_address_eth_balance ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_address_eth_balance_local ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS int_address_eth_withdrawal_by_block ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS int_address_eth_withdrawal_by_block_local ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS int_address_eth_balance_last_diff ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS int_address_eth_balance_last_diff_local ON CLUSTER '{cluster}';
