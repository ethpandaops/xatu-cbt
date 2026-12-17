-- ============================================================================
-- Rollback: Drop all tables created in migration 238
-- ============================================================================
DROP TABLE IF EXISTS int_verifier_precompile_call ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS int_verifier_precompile_call_local ON CLUSTER '{cluster}';
