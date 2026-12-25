DROP TABLE IF EXISTS int_scroll_message_relay ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS int_scroll_message_relay_local ON CLUSTER '{cluster}';

ALTER TABLE int_op_withdrawal_check_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `chain` 'OP Stack chain whose L2ToL1MessagePasser was read, such as op_mainnet',
    COMMENT COLUMN `withdrawal_hash` 'Withdrawal hash proven on L1, lowercase 0x-prefixed',
    COMMENT COLUMN `sent` 'L2ToL1MessagePasser.sentMessages(withdrawal_hash) at the L2 finalized block: true when sent, false when two endpoints on different hosts both returned false, NULL when no answer was confirmed',
    MODIFY COMMENT 'One row per read of OP Stack L2ToL1MessagePasser.sentMessages for a withdrawal proven on L1. A true answer is final, false and NULL answers are read again on later runs.';

ALTER TABLE int_op_withdrawal_check ON CLUSTER '{cluster}'
    COMMENT COLUMN `chain` 'OP Stack chain whose L2ToL1MessagePasser was read, such as op_mainnet',
    COMMENT COLUMN `withdrawal_hash` 'Withdrawal hash proven on L1, lowercase 0x-prefixed',
    COMMENT COLUMN `sent` 'L2ToL1MessagePasser.sentMessages(withdrawal_hash) at the L2 finalized block: true when sent, false when two endpoints on different hosts both returned false, NULL when no answer was confirmed',
    MODIFY COMMENT 'One row per read of OP Stack L2ToL1MessagePasser.sentMessages for a withdrawal proven on L1. A true answer is final, false and NULL answers are read again on later runs.';
