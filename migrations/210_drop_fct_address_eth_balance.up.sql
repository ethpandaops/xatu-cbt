-- ============================================================================
-- Migration 210: Drop fct_address_eth_balance
-- ============================================================================
-- Removes the hourly current-balance table from migration 194. Its model and
-- test have been removed: fct_address_eth_balance_daily holds the same balances
-- per day, with genesis allocations, proof-of-work rewards and key exposure.
-- int_address_eth_balance_last_diff and int_address_eth_withdrawal_by_slot stay,
-- because the daily models read them.
-- ============================================================================

DROP TABLE IF EXISTS fct_address_eth_balance ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_address_eth_balance_local ON CLUSTER '{cluster}' SYNC;
