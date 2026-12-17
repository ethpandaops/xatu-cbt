CREATE TABLE int_arbitrum_delayed_message_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `chain` LowCardinality(String) COMMENT 'Arbitrum chain of the bridge, such as arbitrum_one' CODEC(ZSTD(1)),
    `message_index` UInt64 COMMENT 'Position of the message in the bridge delayed inbox' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the MessageDelivered event' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of its transaction in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that delivered the message' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the MessageDelivered event in the block' CODEC(ZSTD(1)),
    `bridge` String COMMENT 'Bridge that queued the message, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `inbox` String COMMENT 'Contract that delivered the message to the bridge, such as the Inbox or SequencerInbox' CODEC(ZSTD(1)),
    `inbox_registered` Bool COMMENT 'Whether dim_bridge_contract lists the inbox for this chain as an inbox or sequencer inbox' CODEC(ZSTD(1)),
    `kind` UInt8 COMMENT 'Arbitrum message type number' CODEC(ZSTD(1)),
    `kind_name` LowCardinality(String) COMMENT 'Message type: l2_message, l2_funded_by_l1, submit_retryable, eth_deposit, batch_posting_report, initialize, rollup_event or unknown' CODEC(ZSTD(1)),
    `sender` String COMMENT 'Sender as the bridge recorded it. The Inbox records the L1 caller aliased for L2' CODEC(ZSTD(1)),
    `l1_sender` String COMMENT 'L1 account that sent the message: sender unaliased for messages from a registered Inbox, otherwise sender as recorded' CODEC(ZSTD(1)),
    `message_data_hash` FixedString(66) COMMENT 'Hash of the message data the bridge committed to' CODEC(ZSTD(1)),
    `before_inbox_acc` FixedString(66) COMMENT 'Delayed inbox accumulator before this message' CODEC(ZSTD(1)),
    `base_fee_l1` UInt256 COMMENT 'L1 base fee in wei when the message was queued' CODEC(ZSTD(1)),
    `data_length` Nullable(UInt32) COMMENT 'Length of the message data in bytes, or null when no InboxMessageDelivered event carried it' CODEC(ZSTD(1)),
    `data_hash_matches` Nullable(Bool) COMMENT 'Whether the keccak256 of the logged message data equals message_data_hash, or null without logged data' CODEC(ZSTD(1)),
    `eth_value` UInt256 COMMENT 'ETH in wei the message brought into the bridge: the eth_deposit amount, the whole retryable deposit including its L2 fees and any ETH a WETH gateway unwrapped, or the funded L2 transaction value' CODEC(ZSTD(1)),
    `l2_to` Nullable(String) COMMENT 'L2 recipient of an eth_deposit, retryable or funded L2 transaction, or null for other kinds' CODEC(ZSTD(1)),
    `l2_call_value` Nullable(UInt256) COMMENT 'ETH in wei a retryable passes to its L2 call' CODEC(ZSTD(1)),
    `max_submission_cost` Nullable(UInt256) COMMENT 'Most a retryable pays in wei to be submitted' CODEC(ZSTD(1)),
    `excess_fee_refund_address` Nullable(String) COMMENT 'L2 account a retryable refunds unused fees to' CODEC(ZSTD(1)),
    `call_value_refund_address` Nullable(String) COMMENT 'L2 account a retryable refunds its call value to if it is cancelled' CODEC(ZSTD(1)),
    `gas_limit` Nullable(UInt256) COMMENT 'L2 gas limit of a retryable' CODEC(ZSTD(1)),
    `max_fee_per_gas` Nullable(UInt256) COMMENT 'L2 max fee per gas in wei of a retryable' CODEC(ZSTD(1)),
    `gateway` Nullable(String) COMMENT 'Contract that sent the message and emitted a DepositInitiated event for it, or null. Any contract can, so check gateway_registered' CODEC(ZSTD(1)),
    `gateway_registered` Nullable(Bool) COMMENT 'Whether dim_bridge_contract lists the gateway as a token gateway for this chain, or null without a gateway' CODEC(ZSTD(1)),
    `token_address` Nullable(String) COMMENT 'L1 token the gateway reports depositing, or null without a gateway' CODEC(ZSTD(1)),
    `token_amount` Nullable(UInt256) COMMENT 'Amount the gateway reports depositing, in the token base unit, or null without a gateway' CODEC(ZSTD(1)),
    `token_from` Nullable(String) COMMENT 'L1 account the gateway reports taking the tokens from, or null without a gateway' CODEC(ZSTD(1)),
    `token_to` Nullable(String) COMMENT 'L2 account the gateway deposit credits, or null without a gateway' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (chain, message_index)
COMMENT 'Every message queued in the delayed inbox of an Arbitrum Nitro bridge, with its decoded data';

CREATE TABLE int_arbitrum_delayed_message ON CLUSTER '{cluster}' AS int_arbitrum_delayed_message_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_arbitrum_delayed_message_local,
    cityHash64(chain, message_index)
);

CREATE TABLE int_arbitrum_sequencer_batch_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `chain` LowCardinality(String) COMMENT 'Arbitrum chain of the sequencer inbox, such as arbitrum_one' CODEC(ZSTD(1)),
    `batch_sequence_number` UInt64 COMMENT 'Sequence number of the batch' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the SequencerBatchDelivered event' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of its transaction in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that posted the batch' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the event in the block' CODEC(ZSTD(1)),
    `sequencer_inbox` String COMMENT 'SequencerInbox that accepted the batch, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `before_acc` FixedString(66) COMMENT 'Sequencer inbox accumulator before the batch' CODEC(ZSTD(1)),
    `after_acc` FixedString(66) COMMENT 'Sequencer inbox accumulator after the batch' CODEC(ZSTD(1)),
    `delayed_acc` FixedString(66) COMMENT 'Delayed inbox accumulator the batch read up to' CODEC(ZSTD(1)),
    `after_delayed_messages_read` UInt64 COMMENT 'Number of delayed messages the chain had read once this batch was included' CODEC(DoubleDelta, ZSTD(1)),
    `min_timestamp` UInt64 COMMENT 'Earliest L2 timestamp the batch may use, in unix seconds' CODEC(ZSTD(1)),
    `max_timestamp` UInt64 COMMENT 'Latest L2 timestamp the batch may use, in unix seconds' CODEC(ZSTD(1)),
    `min_block_number` UInt64 COMMENT 'Earliest L1 block number the batch may use' CODEC(ZSTD(1)),
    `max_block_number` UInt64 COMMENT 'Latest L1 block number the batch may use' CODEC(ZSTD(1)),
    `data_location` LowCardinality(String) COMMENT 'Where the batch data is: tx_input, separate_batch_event, no_data (forced inclusion), blob or unknown' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (chain, batch_sequence_number)
COMMENT 'Every batch an Arbitrum sequencer inbox accepted';

CREATE TABLE int_arbitrum_sequencer_batch ON CLUSTER '{cluster}' AS int_arbitrum_sequencer_batch_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_arbitrum_sequencer_batch_local,
    cityHash64(chain, batch_sequence_number)
);

CREATE TABLE int_arbitrum_rollup_event_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `chain` LowCardinality(String) COMMENT 'Arbitrum chain of the contract, such as arbitrum_one' CODEC(ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the event' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of its transaction in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the event in the block' CODEC(ZSTD(1)),
    `contract` String COMMENT 'Rollup or Outbox that emitted the event, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `event_name` LowCardinality(String) COMMENT 'node_created, node_confirmed, node_rejected, challenge_started (rollups before BoLD), assertion_created, assertion_confirmed (BoLD rollups) or send_root_updated (Outbox)' CODEC(ZSTD(1)),
    `assertion_hash` Nullable(FixedString(66)) COMMENT 'Assertion hash, or the node hash before BoLD. Null for events that name a node by number' CODEC(ZSTD(1)),
    `parent_assertion_hash` Nullable(FixedString(66)) COMMENT 'Assertion or node the new one builds on, for created events' CODEC(ZSTD(1)),
    `node_num` Nullable(UInt64) COMMENT 'Node number, for rollups before BoLD. The challenged node for challenge_started' CODEC(ZSTD(1)),
    `l2_block_hash` Nullable(FixedString(66)) COMMENT 'L2 block hash the assertion claims or confirms' CODEC(ZSTD(1)),
    `send_root` Nullable(FixedString(66)) COMMENT 'Root of L2 to L1 messages the assertion claims or confirms' CODEC(ZSTD(1)),
    `inbox_batch` Nullable(UInt64) COMMENT 'Sequencer batch the claimed state has read up to, for created events' CODEC(ZSTD(1)),
    `inbox_position` Nullable(UInt64) COMMENT 'Position within that batch, for created events' CODEC(ZSTD(1)),
    `machine_status` Nullable(UInt8) COMMENT 'Claimed machine status: 0 running, 1 finished, 2 errored, for created events' CODEC(ZSTD(1)),
    `inbox_max_count` Nullable(UInt64) COMMENT 'Sequencer batches posted when the assertion was made, for created events' CODEC(ZSTD(1)),
    `wasm_module_root` Nullable(FixedString(66)) COMMENT 'WASM module root the assertion is checked against, for created events. For BoLD, the root its parent recorded' CODEC(ZSTD(1)),
    `required_stake` Nullable(UInt256) COMMENT 'Stake required to make the assertion, in the stake token base unit, as its parent recorded, for BoLD assertions' CODEC(ZSTD(1)),
    `challenge_manager` Nullable(String) COMMENT 'Challenge manager that settles rivals of the assertion, as its parent recorded, for BoLD assertions' CODEC(ZSTD(1)),
    `confirm_period_blocks` Nullable(UInt64) COMMENT 'L1 blocks the assertion must wait before it can be confirmed, as its parent recorded, for BoLD assertions' CODEC(ZSTD(1)),
    `challenge_index` Nullable(UInt64) COMMENT 'Challenge number, for challenge_started' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (chain, block_number, transaction_hash, log_index)
COMMENT 'Assertion, confirmation and challenge events of Arbitrum rollups, and Outbox send root updates';

CREATE TABLE int_arbitrum_rollup_event ON CLUSTER '{cluster}' AS int_arbitrum_rollup_event_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_arbitrum_rollup_event_local,
    cityHash64(chain, block_number)
);

CREATE TABLE fct_arbitrum_assertion_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `chain` LowCardinality(String) COMMENT 'Arbitrum chain of the rollup, such as arbitrum_one' CODEC(ZSTD(1)),
    `assertion_hash` FixedString(66) COMMENT 'Assertion hash, or the node hash before BoLD' CODEC(ZSTD(1)),
    `rollup` String COMMENT 'Rollup contract the assertion was made on, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `node_num` Nullable(UInt64) COMMENT 'Node number, for rollups before BoLD' CODEC(ZSTD(1)),
    `parent_assertion_hash` FixedString(66) COMMENT 'Assertion this one builds on' CODEC(ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block the assertion was made in' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of that block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that made the assertion' CODEC(ZSTD(1)),
    `l2_block_hash` FixedString(66) COMMENT 'L2 block hash the assertion claims' CODEC(ZSTD(1)),
    `send_root` FixedString(66) COMMENT 'Root of L2 to L1 messages the assertion claims' CODEC(ZSTD(1)),
    `inbox_batch` UInt64 COMMENT 'Sequencer batch the claimed state has read up to' CODEC(ZSTD(1)),
    `machine_status` UInt8 COMMENT 'Claimed machine status: 0 running, 1 finished, 2 errored' CODEC(ZSTD(1)),
    `wasm_module_root` FixedString(66) COMMENT 'WASM module root the assertion is checked against' CODEC(ZSTD(1)),
    `required_stake` Nullable(UInt256) COMMENT 'Stake required to make the assertion, in the stake token base unit, for BoLD assertions' CODEC(ZSTD(1)),
    `confirm_period_blocks` Nullable(UInt64) COMMENT 'L1 blocks the assertion must wait before it can be confirmed, for BoLD assertions' CODEC(ZSTD(1)),
    `sibling_count` UInt32 COMMENT 'Other assertions with the same parent. Above zero means rival claims, and so a challenge' CODEC(ZSTD(1)),
    `status` LowCardinality(String) COMMENT 'pending, confirmed, rejected (by a NodeRejected event, or because a later assertion on the rollup was confirmed, which BoLD rollups signal no other way) or superseded (its rollup was replaced first)' CODEC(ZSTD(1)),
    `confirmed_block_number` Nullable(UInt32) COMMENT 'Block the assertion was confirmed in' CODEC(ZSTD(1)),
    `confirmed_date_time` Nullable(DateTime) COMMENT 'Timestamp of that block' CODEC(ZSTD(1)),
    `confirmed_transaction_hash` Nullable(FixedString(66)) COMMENT 'Transaction that confirmed the assertion' CODEC(ZSTD(1)),
    `confirmation_matches_claim` Nullable(Bool) COMMENT 'Whether the confirmed L2 block hash and send root equal the claimed ones' CODEC(ZSTD(1)),
    `outbox_root_set` Nullable(Bool) COMMENT 'Whether an Outbox recorded the confirmed send root in the confirming transaction' CODEC(ZSTD(1)),
    `rejected_block_number` Nullable(UInt32) COMMENT 'Block of the NodeRejected event, or of the confirmation that made the assertion unconfirmable' CODEC(ZSTD(1)),
    `rejected_date_time` Nullable(DateTime) COMMENT 'Timestamp of that block' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) ORDER BY (chain, assertion_hash)
COMMENT 'The current state of every Arbitrum rollup assertion, before and after BoLD';

CREATE TABLE fct_arbitrum_assertion ON CLUSTER '{cluster}' AS fct_arbitrum_assertion_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_arbitrum_assertion_local,
    cityHash64(chain, assertion_hash)
);

CREATE TABLE fct_arbitrum_message_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `chain` LowCardinality(String) COMMENT 'Arbitrum chain of the bridge, such as arbitrum_one' CODEC(ZSTD(1)),
    `message_index` UInt64 COMMENT 'Position of the message in the bridge delayed inbox' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block the message was queued in' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of that block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that delivered the message' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the MessageDelivered event in the block' CODEC(ZSTD(1)),
    `bridge` String COMMENT 'Bridge that queued the message, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `inbox` String COMMENT 'Contract that delivered the message to the bridge' CODEC(ZSTD(1)),
    `inbox_registered` Bool COMMENT 'Whether dim_bridge_contract lists the inbox for this chain' CODEC(ZSTD(1)),
    `kind_name` LowCardinality(String) COMMENT 'Message type, as in int_arbitrum_delayed_message' CODEC(ZSTD(1)),
    `l1_sender` String COMMENT 'L1 account that sent the message, unaliased for messages from a registered Inbox' CODEC(ZSTD(1)),
    `eth_value` UInt256 COMMENT 'ETH in wei the message brought into the bridge, including retryable fees and ETH a WETH gateway unwrapped' CODEC(ZSTD(1)),
    `l2_to` Nullable(String) COMMENT 'L2 recipient of an eth_deposit, retryable or funded L2 transaction' CODEC(ZSTD(1)),
    `gateway` Nullable(String) COMMENT 'Contract that sent the message with a DepositInitiated event for it, or null' CODEC(ZSTD(1)),
    `gateway_registered` Nullable(Bool) COMMENT 'Whether dim_bridge_contract lists the gateway as a token gateway for this chain' CODEC(ZSTD(1)),
    `token_address` Nullable(String) COMMENT 'L1 token the gateway reports depositing' CODEC(ZSTD(1)),
    `token_amount` Nullable(UInt256) COMMENT 'Amount the gateway reports depositing, in the token base unit' CODEC(ZSTD(1)),
    `data_hash_matches` Nullable(Bool) COMMENT 'Whether the logged message data hashes to the committed hash, or null without logged data' CODEC(ZSTD(1)),
    `included_batch_sequence_number` Nullable(UInt64) COMMENT 'First sequencer batch that read the message, or null while none has' CODEC(ZSTD(1)),
    `included_block_number` Nullable(UInt32) COMMENT 'Block of that batch' CODEC(ZSTD(1)),
    `included_date_time` Nullable(DateTime) COMMENT 'Timestamp of that block' CODEC(ZSTD(1)),
    `inclusion_delay_seconds` Nullable(UInt32) COMMENT 'Seconds from queueing the message to the batch that read it' CODEC(ZSTD(1)),
    `force_included` Nullable(Bool) COMMENT 'Whether that batch was a forced inclusion, which carries no data' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (chain, message_index)
COMMENT 'Every L1 to L2 message queued in an Arbitrum Nitro bridge, and the sequencer batch that included it';

CREATE TABLE fct_arbitrum_message ON CLUSTER '{cluster}' AS fct_arbitrum_message_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_arbitrum_message_local,
    cityHash64(chain, message_index)
);

CREATE TABLE fct_arbitrum_deposit_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `chain` LowCardinality(String) COMMENT 'Arbitrum chain of the bridge, such as arbitrum_one' CODEC(ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block the deposit message was queued in' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of that block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that made the deposit' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the MessageDelivered event in the block' CODEC(ZSTD(1)),
    `token_address` Nullable(String) COMMENT 'L1 token deposited through a registered gateway, or null for ETH. WETH gateway deposits name WETH, while the bridge receives ETH' CODEC(ZSTD(1)),
    `amount` UInt256 COMMENT 'Amount in the token base unit, or for ETH the wei the message brought into the bridge, including retryable fees' CODEC(ZSTD(1)),
    `from_address` String COMMENT 'L1 account the deposit came from' CODEC(ZSTD(1)),
    `to_address` String COMMENT 'L2 account the deposit credits. For a retryable, its call target, while unused fees are refunded to its refund addresses' CODEC(ZSTD(1)),
    `message_index` UInt64 COMMENT 'Delayed inbox message that carries the deposit' CODEC(ZSTD(1)),
    `deposit_type` LowCardinality(String) COMMENT 'token (deposit through a registered gateway), eth (eth_deposit message), retryable (ETH sent with a retryable) or l2_transaction (ETH sent with an L1-funded L2 transaction)' CODEC(ZSTD(1)),
    `eth_value` UInt256 COMMENT 'ETH in wei the message brought into the bridge, for every deposit type' CODEC(ZSTD(1)),
    `gateway` Nullable(String) COMMENT 'Contract that sent the message with a DepositInitiated event for it, registered or not' CODEC(ZSTD(1)),
    `gateway_registered` Nullable(Bool) COMMENT 'Whether dim_bridge_contract lists the gateway as a token gateway for this chain. An unregistered gateway deposit is typed by its ETH' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (chain, message_index)
COMMENT 'Every ETH and ERC-20 deposit through an Arbitrum Nitro bridge: one row per delayed message that carries value or a registered gateway deposit';

CREATE TABLE fct_arbitrum_deposit ON CLUSTER '{cluster}' AS fct_arbitrum_deposit_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_arbitrum_deposit_local,
    cityHash64(chain, message_index)
);

CREATE TABLE fct_arbitrum_withdrawal_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `chain` LowCardinality(String) COMMENT 'Arbitrum chain of the bridge, such as arbitrum_one' CODEC(ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block the bridge made the call in' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of that block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that executed the withdrawal' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the BridgeCallTriggered event in the block' CODEC(ZSTD(1)),
    `token_address` Nullable(String) COMMENT 'L1 token withdrawn through a registered gateway, or null for ETH and for calls without value (withdrawal_type call)' CODEC(ZSTD(1)),
    `amount` UInt256 COMMENT 'Amount in the token base unit, or wei for ETH' CODEC(ZSTD(1)),
    `from_address` String COMMENT 'L2 account that started the withdrawal, or empty when no Outbox execution pairs with the call' CODEC(ZSTD(1)),
    `to_address` String COMMENT 'L1 recipient: the gateway withdrawal recipient, otherwise the bridge call target' CODEC(ZSTD(1)),
    `withdrawal_type` LowCardinality(String) COMMENT 'token (withdrawal through a registered gateway), eth (ETH sent with the call) or call (no value)' CODEC(ZSTD(1)),
    `bridge` String COMMENT 'Bridge that made the call, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `outbox` String COMMENT 'Outbox the bridge made the call for' CODEC(ZSTD(1)),
    `outbox_registered` Bool COMMENT 'Whether dim_bridge_contract lists the outbox for this chain at this block' CODEC(ZSTD(1)),
    `call_to` String COMMENT 'Target of the bridge call' CODEC(ZSTD(1)),
    `eth_value` UInt256 COMMENT 'ETH in wei the bridge sent with the call' CODEC(ZSTD(1)),
    `call_data_length` UInt32 COMMENT 'Length of the bridge call data in bytes' CODEC(ZSTD(1)),
    `outbox_log_index` Nullable(UInt32) COMMENT 'Position of the OutBoxTransactionExecuted event at the same nesting depth, or null when none pairs' CODEC(ZSTD(1)),
    `l2_sender` Nullable(String) COMMENT 'L2 sender from the Outbox execution' CODEC(ZSTD(1)),
    `outbox_entry_index` Nullable(UInt64) COMMENT 'Outbox entry the message belongs to, for Classic outboxes. Zero for Nitro outboxes' CODEC(ZSTD(1)),
    `outbox_transaction_index` Nullable(UInt64) COMMENT 'Index of the spent L2 to L1 message. With outbox and outbox_entry_index it marks the message spent' CODEC(ZSTD(1)),
    `l2_block_number` Nullable(UInt64) COMMENT 'L2 block that sent the message, from the executeTransaction call' CODEC(ZSTD(1)),
    `l2_date_time` Nullable(DateTime) COMMENT 'L2 timestamp of the message, from the executeTransaction call' CODEC(ZSTD(1)),
    `gateway` Nullable(String) COMMENT 'Bridge call target that emitted WithdrawalFinalized during the call, registered or not' CODEC(ZSTD(1)),
    `gateway_registered` Nullable(Bool) COMMENT 'Whether dim_bridge_contract lists the gateway as a token gateway for this chain. An unregistered gateway withdrawal is typed by its ETH' CODEC(ZSTD(1)),
    `gateway_token_address` Nullable(String) COMMENT 'L1 token the gateway reports withdrawing, registered or not' CODEC(ZSTD(1)),
    `gateway_token_amount` Nullable(UInt256) COMMENT 'Amount the gateway reports withdrawing, in the token base unit, registered or not' CODEC(ZSTD(1)),
    `exit_num` Nullable(UInt256) COMMENT 'Gateway exit number of the token withdrawal' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (chain, block_number, transaction_hash, log_index)
COMMENT 'Every call an Arbitrum bridge made for an outbox: executed L2 to L1 withdrawals of ETH, tokens and messages. ETH leaving the bridge is eth_value in every row';

CREATE TABLE fct_arbitrum_withdrawal ON CLUSTER '{cluster}' AS fct_arbitrum_withdrawal_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_arbitrum_withdrawal_local,
    cityHash64(chain, block_number)
);
