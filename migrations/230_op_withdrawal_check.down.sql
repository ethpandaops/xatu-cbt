ALTER TABLE fct_op_withdrawal ON CLUSTER '{cluster}' DROP COLUMN IF EXISTS `l2_sent`, DROP COLUMN IF EXISTS `l2_sent_confirmed_false`;
ALTER TABLE fct_op_withdrawal_local ON CLUSTER '{cluster}' DROP COLUMN IF EXISTS `l2_sent`, DROP COLUMN IF EXISTS `l2_sent_confirmed_false`;

DROP TABLE IF EXISTS int_op_withdrawal_check ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS int_op_withdrawal_check_local ON CLUSTER '{cluster}';
