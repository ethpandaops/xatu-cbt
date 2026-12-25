CREATE TABLE int_scroll_message_relay_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the RelayedMessage event' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of its transaction in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the event in the block' CODEC(ZSTD(1)),
    `message_hash` FixedString(66) COMMENT 'Hash of the message, as L2ScrollMessenger records it when the message is sent' CODEC(ZSTD(1)),
    `message_sender` Nullable(String) COMMENT 'Account on Scroll that sent the message, lowercase 0x-prefixed. NULL when no call in the transaction re-hashes to message_hash' CODEC(ZSTD(1)),
    `message_target` Nullable(String) COMMENT 'Account on L1 the message paid or called, lowercase 0x-prefixed. For ETH and token withdrawals through the Scroll bridge it is the gateway, which pays the recipient' CODEC(ZSTD(1)),
    `message_value` Nullable(UInt256) COMMENT 'ETH the message moved, in wei' CODEC(ZSTD(1)),
    `message_data_size` Nullable(UInt32) COMMENT 'Bytes of calldata the message called its target with' CODEC(ZSTD(1)),
    `caller` Nullable(String) COMMENT 'Account that called relayMessageWithProof' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (block_number, transaction_hash, log_index)
COMMENT 'One row per message from Scroll that Scroll''s L1ScrollMessenger relayed on L1, with the ETH it moved';

CREATE TABLE int_scroll_message_relay ON CLUSTER '{cluster}' AS int_scroll_message_relay_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_scroll_message_relay_local,
    cityHash64(block_number)
);

ALTER TABLE int_op_withdrawal_check_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `chain` 'Chain that was asked: an OP Stack chain such as op_mainnet, or scroll',
    COMMENT COLUMN `withdrawal_hash` 'Withdrawal hash proven on L1, or the hash of a Scroll message relayed on L1, lowercase 0x-prefixed',
    COMMENT COLUMN `sent` 'Whether the L2 sent it, at the L2 finalized block: L2ToL1MessagePasser.sentMessages, or on Scroll a non-zero L2ScrollMessenger.messageSendTimestamp. True when sent, false when two endpoints on different hosts both said no, NULL when no answer was confirmed',
    MODIFY COMMENT 'One row per read of whether an L2 sent a withdrawal proven, or on Scroll paid, on L1. A true answer is final, false and NULL answers are read again on later runs.';

ALTER TABLE int_op_withdrawal_check ON CLUSTER '{cluster}'
    COMMENT COLUMN `chain` 'Chain that was asked: an OP Stack chain such as op_mainnet, or scroll',
    COMMENT COLUMN `withdrawal_hash` 'Withdrawal hash proven on L1, or the hash of a Scroll message relayed on L1, lowercase 0x-prefixed',
    COMMENT COLUMN `sent` 'Whether the L2 sent it, at the L2 finalized block: L2ToL1MessagePasser.sentMessages, or on Scroll a non-zero L2ScrollMessenger.messageSendTimestamp. True when sent, false when two endpoints on different hosts both said no, NULL when no answer was confirmed',
    MODIFY COMMENT 'One row per read of whether an L2 sent a withdrawal proven, or on Scroll paid, on L1. A true answer is final, false and NULL answers are read again on later runs.';
