CREATE TABLE int_layerzero_packet_sent_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the event' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of its transaction in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the event in the block' CODEC(ZSTD(1)),
    `guid` FixedString(66) COMMENT 'Globally unique packet ID the endpoint assigned' CODEC(ZSTD(1)),
    `nonce` UInt64 COMMENT 'Outbound nonce of the sender for this destination and receiver' CODEC(ZSTD(1)),
    `src_eid` UInt32 COMMENT 'LayerZero endpoint ID of the source, 30101 for Ethereum' CODEC(ZSTD(1)),
    `sender` String COMMENT 'App on Ethereum that sent the packet, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `dst_eid` UInt32 COMMENT 'LayerZero endpoint ID of the destination chain' CODEC(ZSTD(1)),
    `receiver` String COMMENT 'Receiver on the destination chain as 32 bytes, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `message_size` UInt32 COMMENT 'Length of the app message in bytes' CODEC(ZSTD(1)),
    `options` String COMMENT 'Executor and DVN options the sender passed, 0x-prefixed hex' CODEC(ZSTD(1)),
    `send_library` String COMMENT 'Message library that encoded the packet and paid its workers' CODEC(ZSTD(1)),
    `executor` Nullable(String) COMMENT 'Executor paid to deliver the packet, from ExecutorFeePaid, or null when the send library emitted none, as for lzRead packets' CODEC(ZSTD(1)),
    `executor_fee` Nullable(UInt256) COMMENT 'Fee paid to the executor in wei' CODEC(ZSTD(1)),
    `required_dvns` Array(String) COMMENT 'Required DVNs paid to verify the packet, from DVNFeePaid' CODEC(ZSTD(1)),
    `optional_dvns` Array(String) COMMENT 'Optional DVNs paid to verify the packet, from DVNFeePaid' CODEC(ZSTD(1)),
    `dvn_fees` Array(UInt256) COMMENT 'Fee paid to each DVN in wei, required DVNs first' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (block_number, log_index)
COMMENT 'Every packet sent out of Ethereum through the LayerZero EndpointV2, with the DVNs and executor its send library paid';

CREATE TABLE int_layerzero_packet_sent ON CLUSTER '{cluster}' AS int_layerzero_packet_sent_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_layerzero_packet_sent_local,
    cityHash64(block_number, log_index)
);

CREATE TABLE int_layerzero_dvn_verification_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the event' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of its transaction in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the event in the block' CODEC(ZSTD(1)),
    `library` String COMMENT 'Receive library the verification was submitted to' CODEC(ZSTD(1)),
    `dvn` String COMMENT 'Account that submitted the verification, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `src_eid` UInt32 COMMENT 'LayerZero endpoint ID of the source chain' CODEC(ZSTD(1)),
    `sender` String COMMENT 'Sender on the source chain as 32 bytes, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `nonce` UInt64 COMMENT 'Nonce of the packet' CODEC(ZSTD(1)),
    `dst_eid` UInt32 COMMENT 'LayerZero endpoint ID of the destination in the header, 30101 for Ethereum' CODEC(ZSTD(1)),
    `receiver` String COMMENT 'Receiver from the header as an address, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `payload_hash` FixedString(66) COMMENT 'Payload hash the DVN vouched for' CODEC(ZSTD(1)),
    `confirmations` UInt64 COMMENT 'Source chain block confirmations the DVN waited for' CODEC(ZSTD(1)),
    INDEX idx_block_number block_number TYPE minmax GRANULARITY 1
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (receiver, src_eid, sender, nonce, block_number, log_index)
COMMENT 'Every packet verification a DVN submitted to a LayerZero receive library on Ethereum';

CREATE TABLE int_layerzero_dvn_verification ON CLUSTER '{cluster}' AS int_layerzero_dvn_verification_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_layerzero_dvn_verification_local,
    cityHash64(receiver, src_eid, sender, nonce)
);

CREATE TABLE int_layerzero_packet_inbound_event_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the event' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of its transaction in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the event in the block' CODEC(ZSTD(1)),
    `event_name` LowCardinality(String) COMMENT 'packet_verified, packet_delivered, lz_receive_alert, packet_nilified, packet_burnt or inbound_nonce_skipped' CODEC(ZSTD(1)),
    `src_eid` UInt32 COMMENT 'LayerZero endpoint ID of the source chain' CODEC(ZSTD(1)),
    `sender` String COMMENT 'Sender on the source chain as 32 bytes, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `nonce` UInt64 COMMENT 'Nonce of the packet' CODEC(ZSTD(1)),
    `receiver` String COMMENT 'App on Ethereum the packet is for, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `guid` FixedString(66) COMMENT 'Globally unique packet ID, computed from the origin and receiver' CODEC(ZSTD(1)),
    `payload_hash` Nullable(FixedString(66)) COMMENT 'Payload hash committed, nilified or burnt, or for lz_receive_alert keccak256 of the guid and message it reports' CODEC(ZSTD(1)),
    `executor` Nullable(String) COMMENT 'Account that reported the failure, for lz_receive_alert. The endpoint does not check who calls it' CODEC(ZSTD(1)),
    `gas` Nullable(UInt256) COMMENT 'Gas the executor gave lzReceive, for lz_receive_alert' CODEC(ZSTD(1)),
    `value` Nullable(UInt256) COMMENT 'Wei the executor sent with lzReceive, for lz_receive_alert' CODEC(ZSTD(1)),
    `reason` Nullable(String) COMMENT 'Revert data of the failed lzReceive, 0x-prefixed hex, for lz_receive_alert' CODEC(ZSTD(1)),
    INDEX idx_block_number block_number TYPE minmax GRANULARITY 1
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (receiver, src_eid, sender, nonce, block_number, log_index)
COMMENT 'LayerZero EndpointV2 events about packets arriving on Ethereum: commits, deliveries, failed execution alerts and voided packets';

CREATE TABLE int_layerzero_packet_inbound_event ON CLUSTER '{cluster}' AS int_layerzero_packet_inbound_event_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_layerzero_packet_inbound_event_local,
    cityHash64(receiver, src_eid, sender, nonce)
);

CREATE TABLE int_layerzero_lz_receive_call_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the call' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of its transaction in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that made the call' CODEC(ZSTD(1)),
    `internal_index` UInt32 COMMENT 'Position of the call frame in the transaction trace' CODEC(ZSTD(1)),
    `trace_address` String COMMENT 'Path of the call frame in the trace, empty for the root' CODEC(ZSTD(1)),
    `src_eid` UInt32 COMMENT 'LayerZero endpoint ID of the source chain' CODEC(ZSTD(1)),
    `sender` String COMMENT 'Sender on the source chain as 32 bytes, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `nonce` UInt64 COMMENT 'Nonce of the packet' CODEC(ZSTD(1)),
    `receiver` String COMMENT 'App on Ethereum the packet is for, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `guid` FixedString(66) COMMENT 'Packet ID passed to lzReceive' CODEC(ZSTD(1)),
    `payload_hash` FixedString(66) COMMENT 'keccak256 of the guid and message passed, which the endpoint checks against the committed payload hash' CODEC(ZSTD(1)),
    `caller` String COMMENT 'Account that called lzReceive, usually an executor' CODEC(ZSTD(1)),
    `value` UInt256 COMMENT 'Wei sent with the call' CODEC(ZSTD(1)),
    `gas` UInt64 COMMENT 'Gas given to the call' CODEC(ZSTD(1)),
    `gas_used` UInt64 COMMENT 'Gas the call used' CODEC(ZSTD(1)),
    `error` Nullable(String) COMMENT 'Error of the call frame, null when it did not revert' CODEC(ZSTD(1)),
    `succeeded` Bool COMMENT 'Whether the call, its ancestors and the transaction all finished without an error' CODEC(ZSTD(1)),
    INDEX idx_block_number block_number TYPE minmax GRANULARITY 1
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (receiver, src_eid, sender, nonce, block_number, transaction_hash, internal_index)
COMMENT 'Every call to lzReceive on the LayerZero EndpointV2, including the ones that reverted';

CREATE TABLE int_layerzero_lz_receive_call ON CLUSTER '{cluster}' AS int_layerzero_lz_receive_call_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_layerzero_lz_receive_call_local,
    cityHash64(receiver, src_eid, sender, nonce)
);

CREATE TABLE fct_layerzero_packet_inbound_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `receiver` String COMMENT 'App on Ethereum the packet is for, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `src_eid` UInt32 COMMENT 'LayerZero endpoint ID of the source chain' CODEC(ZSTD(1)),
    `sender` String COMMENT 'Sender on the source chain as 32 bytes, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `nonce` UInt64 COMMENT 'Nonce of the packet' CODEC(ZSTD(1)),
    `guid` FixedString(66) COMMENT 'Globally unique packet ID, computed from the origin and receiver' CODEC(ZSTD(1)),
    `status` LowCardinality(String) COMMENT 'delivered, cleared, burnt, skipped, nilified, failed (committed, then a reported or reverted attempt with the committed payload), committed, verifying or unverified' CODEC(ZSTD(1)),
    `payload_hash` Nullable(FixedString(66)) COMMENT 'Payload hash the endpoint committed, null before a commit' CODEC(ZSTD(1)),
    `verifiers` Array(String) COMMENT 'Every account that submitted a verification for this packet, sorted. Anyone can, so check them against the receiver DVN configuration' CODEC(ZSTD(1)),
    `verified_dvns` Array(String) COMMENT 'Accounts that verified payload_hash, sorted, empty before a commit' CODEC(ZSTD(1)),
    `conflicting_dvns` Array(String) COMMENT 'Accounts that verified a different payload hash than the one committed, sorted, empty before a commit' CODEC(ZSTD(1)),
    `first_verified_block_number` Nullable(UInt32) COMMENT 'Block of the first verification by any account' CODEC(ZSTD(1)),
    `first_verified_date_time` Nullable(DateTime) COMMENT 'Timestamp of that block' CODEC(ZSTD(1)),
    `commit_count` UInt32 COMMENT 'PacketVerified events for the packet' CODEC(ZSTD(1)),
    `committed_block_number` Nullable(UInt32) COMMENT 'Block of the latest PacketVerified' CODEC(ZSTD(1)),
    `committed_date_time` Nullable(DateTime) COMMENT 'Timestamp of that block' CODEC(ZSTD(1)),
    `committed_transaction_hash` Nullable(FixedString(66)) COMMENT 'Transaction of the latest PacketVerified' CODEC(ZSTD(1)),
    `delivered` Bool COMMENT 'Whether the endpoint emitted PacketDelivered, by executing or clearing the packet' CODEC(ZSTD(1)),
    `executed` Bool COMMENT 'Whether the delivery came from an lzReceive call that succeeded, rather than the receiver clearing it' CODEC(ZSTD(1)),
    `delivered_block_number` Nullable(UInt32) COMMENT 'Block of the PacketDelivered' CODEC(ZSTD(1)),
    `delivered_date_time` Nullable(DateTime) COMMENT 'Timestamp of that block' CODEC(ZSTD(1)),
    `delivered_transaction_hash` Nullable(FixedString(66)) COMMENT 'Transaction of the PacketDelivered' CODEC(ZSTD(1)),
    `attempt_count` UInt32 COMMENT 'Calls to lzReceive for the packet, including reverted ones' CODEC(ZSTD(1)),
    `failed_attempt_count` UInt32 COMMENT 'Calls to lzReceive for the packet whose changes were reverted' CODEC(ZSTD(1)),
    `last_attempt_error` Nullable(String) COMMENT 'Error of the latest reverted call' CODEC(ZSTD(1)),
    `alert_count` UInt32 COMMENT 'LzReceiveAlert events for the packet' CODEC(ZSTD(1)),
    `last_alert_executor` Nullable(String) COMMENT 'Account that sent the latest LzReceiveAlert, which the endpoint does not check' CODEC(ZSTD(1)),
    `last_alert_reason` Nullable(String) COMMENT 'Revert data of the latest LzReceiveAlert, 0x-prefixed hex' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) ORDER BY (receiver, src_eid, sender, nonce)
COMMENT 'The current state of every LayerZero packet sent to Ethereum: DVN verifications, commit, execution attempts and delivery';

CREATE TABLE fct_layerzero_packet_inbound ON CLUSTER '{cluster}' AS fct_layerzero_packet_inbound_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_layerzero_packet_inbound_local,
    cityHash64(receiver, src_eid, sender, nonce)
);

CREATE TABLE int_layerzero_config_change_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the event' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of its transaction in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the event in the block' CODEC(ZSTD(1)),
    `entry_index` UInt32 COMMENT 'Entry within an event that sets defaults for several endpoint IDs, 0 otherwise' CODEC(ZSTD(1)),
    `contract` String COMMENT 'Contract that emitted the event: the endpoint, a message library or the app for peer_set' CODEC(ZSTD(1)),
    `event_name` LowCardinality(String) COMMENT 'send_library_set, receive_library_set, default_send_library_set, default_receive_library_set, receive_library_timeout_set, default_receive_library_timeout_set, library_registered, delegate_set, uln_config_set, default_uln_config_set, executor_config_set, default_executor_config_set or peer_set' CODEC(ZSTD(1)),
    `oapp` Nullable(String) COMMENT 'App the change applies to, null for defaults and library_registered' CODEC(ZSTD(1)),
    `eid` Nullable(UInt32) COMMENT 'Remote LayerZero endpoint ID the change applies to' CODEC(ZSTD(1)),
    `library` Nullable(String) COMMENT 'Library set or registered, or for timeouts the previous one accepted until expiry. The zero address in an app setting means the default' CODEC(ZSTD(1)),
    `expiry` Nullable(UInt256) COMMENT 'Block until which the previous receive library is accepted, for timeout events' CODEC(ZSTD(1)),
    `delegate` Nullable(String) COMMENT 'Account allowed to configure the app, for delegate_set' CODEC(ZSTD(1)),
    `peer` Nullable(String) COMMENT 'Trusted remote app as 32 bytes, for peer_set' CODEC(ZSTD(1)),
    `executor` Nullable(String) COMMENT 'Executor, for executor config events' CODEC(ZSTD(1)),
    `max_message_size` Nullable(UInt32) COMMENT 'Largest message the executor accepts in bytes, for executor config events' CODEC(ZSTD(1)),
    `confirmations` Nullable(UInt64) COMMENT 'Source block confirmations DVNs wait for, as set. In an app setting 0 uses the default and 18446744073709551615 means none' CODEC(ZSTD(1)),
    `required_dvn_count` Nullable(UInt8) COMMENT 'Number of required DVNs, as set. In an app setting 0 uses the default and 255 means none' CODEC(ZSTD(1)),
    `optional_dvn_count` Nullable(UInt8) COMMENT 'Number of optional DVNs, as set. In an app setting 0 uses the default and 255 means none' CODEC(ZSTD(1)),
    `optional_dvn_threshold` Nullable(UInt8) COMMENT 'Optional DVNs that must verify' CODEC(ZSTD(1)),
    `required_dvns` Array(String) COMMENT 'Required DVNs, for ULN config events' CODEC(ZSTD(1)),
    `optional_dvns` Array(String) COMMENT 'Optional DVNs, for ULN config events' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (block_number, log_index, entry_index)
COMMENT 'Changes to LayerZero libraries, DVN sets, executors, delegates and peers on Ethereum';

CREATE TABLE int_layerzero_config_change ON CLUSTER '{cluster}' AS int_layerzero_config_change_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_layerzero_config_change_local,
    cityHash64(block_number, log_index)
);

CREATE TABLE int_layerzero_oft_transfer_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the event' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of its transaction in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the event in the block' CODEC(ZSTD(1)),
    `oft` String COMMENT 'OFT contract that emitted the event, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `oapp` Nullable(String) COMMENT 'App the endpoint sent or delivered the packet for: the OFT, or the TokenMessaging contract of a Stargate pool. Null for Stargate bus rides and retries, which have no packet in their transaction' CODEC(ZSTD(1)),
    `direction` LowCardinality(String) COMMENT 'sent (OFTSent) or received (OFTReceived)' CODEC(ZSTD(1)),
    `guid` FixedString(66) COMMENT 'Packet ID the tokens travelled in' CODEC(ZSTD(1)),
    `eid` UInt32 COMMENT 'Remote LayerZero endpoint ID: the destination for sent, the source for received' CODEC(ZSTD(1)),
    `account` String COMMENT 'Sender on Ethereum for sent, recipient on Ethereum for received' CODEC(ZSTD(1)),
    `amount_sent_ld` Nullable(UInt256) COMMENT 'Amount debited on Ethereum in local decimals, for sent' CODEC(ZSTD(1)),
    `amount_received_ld` UInt256 COMMENT 'For sent, the amount after dust and fees in Ethereum local decimals. For received, the amount credited on Ethereum' CODEC(ZSTD(1)),
    `mechanism` LowCardinality(String) COMMENT 'lock, release, burn, mint or none, from the token transfer that moved the amount' CODEC(ZSTD(1)),
    `token` Nullable(String) COMMENT 'ERC-20 token of that transfer' CODEC(ZSTD(1)),
    `token_amount` Nullable(UInt256) COMMENT 'Amount of that transfer' CODEC(ZSTD(1)),
    `token_log_index` Nullable(UInt32) COMMENT 'Log index of that transfer' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (block_number, log_index)
COMMENT 'Tokens bridged through LayerZero OFT contracts on Ethereum, confirmed by the EndpointV2, with how the tokens moved';

CREATE TABLE int_layerzero_oft_transfer ON CLUSTER '{cluster}' AS int_layerzero_oft_transfer_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_layerzero_oft_transfer_local,
    cityHash64(block_number, log_index)
);

CREATE TABLE int_layerzero_oft_adapter_transfer_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the transfer' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of its transaction in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction of the transfer' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the Transfer event in the block' CODEC(ZSTD(1)),
    `adapter` String COMMENT 'OFT adapter, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `token` String COMMENT 'Token it holds, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `direction` LowCardinality(String) COMMENT 'in or out of the adapter' CODEC(ZSTD(1)),
    `kind` LowCardinality(String) COMMENT 'lock or release when it bridged tokens, other otherwise' CODEC(ZSTD(1)),
    `counterparty` String COMMENT 'The other side of the transfer' CODEC(ZSTD(1)),
    `amount` UInt256 COMMENT 'Amount transferred in base units of the token' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (adapter, token, block_number, log_index, direction)
COMMENT 'Every transfer of the token a LayerZero OFT adapter holds into or out of it';

CREATE TABLE int_layerzero_oft_adapter_transfer ON CLUSTER '{cluster}' AS int_layerzero_oft_adapter_transfer_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_layerzero_oft_adapter_transfer_local,
    cityHash64(adapter, token)
);

CREATE TABLE fct_layerzero_oft_adapter_balance_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC) of the transfers' CODEC(DoubleDelta, ZSTD(1)),
    `adapter` String COMMENT 'OFT adapter, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `token` String COMMENT 'Token it holds, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `locked_amount` UInt256 COMMENT 'Tokens locked by OFTSent during the day' CODEC(ZSTD(1)),
    `released_amount` UInt256 COMMENT 'Tokens released by OFTReceived during the day' CODEC(ZSTD(1)),
    `other_in_amount` UInt256 COMMENT 'Tokens that came in without bridging' CODEC(ZSTD(1)),
    `other_out_amount` UInt256 COMMENT 'Tokens that went out without bridging' CODEC(ZSTD(1)),
    `lock_count` UInt32 COMMENT 'Lock transfers during the day' CODEC(ZSTD(1)),
    `release_count` UInt32 COMMENT 'Release transfers during the day' CODEC(ZSTD(1)),
    `other_count` UInt32 COMMENT 'Other transfers during the day' CODEC(ZSTD(1)),
    `balance` Int256 COMMENT 'All transfers in minus out since tracking began: the tokens held at the end of the day when tracking covers the whole history of the adapter' CODEC(ZSTD(1)),
    `bridged_balance` Int256 COMMENT 'Locked minus released since the first transfer' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) ORDER BY (adapter, token, day_start_date)
COMMENT 'Daily locks, releases and end-of-day token balance of each LayerZero OFT adapter';

CREATE TABLE fct_layerzero_oft_adapter_balance_daily ON CLUSTER '{cluster}' AS fct_layerzero_oft_adapter_balance_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_layerzero_oft_adapter_balance_daily_local,
    cityHash64(adapter, token)
);
