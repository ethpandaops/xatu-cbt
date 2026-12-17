DROP TABLE IF EXISTS fct_verifier_call_daily ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_verifier_call_daily_local ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_bridge_proof_daily ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_bridge_proof_daily_local ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_bridge_withdrawal_daily ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_bridge_withdrawal_daily_local ON CLUSTER '{cluster}';
ALTER TABLE fct_op_withdrawal ON CLUSTER '{cluster}' DROP COLUMN IF EXISTS `open_past_window`, DROP COLUMN IF EXISTS `needs_reproof`;
ALTER TABLE fct_op_withdrawal_local ON CLUSTER '{cluster}' DROP COLUMN IF EXISTS `open_past_window`, DROP COLUMN IF EXISTS `needs_reproof`;
