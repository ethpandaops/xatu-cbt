---
table: fct_layerzero_packet_inbound
type: incremental
interval:
  type: block
  max: 50000
fill:
  direction: "head"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 30s"
tags:
  - execution
  - bridge
  - layerzero
dependencies:
  - "{{transformation}}.int_layerzero_packet_inbound_event"
  - "{{transformation}}.int_layerzero_dvn_verification"
  - "{{transformation}}.int_layerzero_lz_receive_call"
---
-- The current state of every LayerZero packet sent to Ethereum: one row per
-- receiver and origin (source endpoint ID, sender and nonce), from its DVN
-- verifications, the endpoint's commit, execution attempts and alerts, and its
-- delivery.
--
-- Each run finds the packets with any event in its block range and rebuilds
-- them from all their events, whatever block those are in, so a packet's row
-- picks up later stages as they are processed and the ReplacingMergeTree keeps
-- the newest.
--
-- Any account can submit a verification, report a failed execution with
-- LzReceiveAlert or call lzReceive, so none of those prove much on their own.
-- verifiers lists every account that verified the packet. Once the endpoint
-- commits a payload hash, verified_dvns are the ones that verified that hash and
-- conflicting_dvns the ones that verified another. Whether an account is a DVN
-- the receiver trusts is in its configuration in int_layerzero_config_change.
--
-- status is the latest stage reached:
--   delivered   lzReceive ran on the receiver and succeeded
--   cleared     the receiver or its delegate marked it delivered without executing it
--   burnt, skipped, nilified   the receiver's delegate voided it
--   failed      committed, and since the commit an account reported, or made, a
--               reverted attempt to execute it with the committed payload. A
--               hint, not proof: anyone can replay the payload with too
--               little gas
--   committed   committed and waiting to be executed
--   verifying   verified by at least one account and not committed
--   unverified  only execution attempts, which cannot succeed before a commit
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
touched AS (
    SELECT receiver, src_eid, sender, nonce
    FROM {{ index .dep "{{transformation}}" "int_layerzero_packet_inbound_event" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
    UNION DISTINCT
    SELECT receiver, src_eid, sender, nonce
    FROM {{ index .dep "{{transformation}}" "int_layerzero_dvn_verification" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND dst_eid = 30101
    UNION DISTINCT
    SELECT receiver, src_eid, sender, nonce
    FROM {{ index .dep "{{transformation}}" "int_layerzero_lz_receive_call" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
),
endpoint AS (
    SELECT
        receiver,
        src_eid,
        sender,
        nonce,
        toUInt32(countIf(event_name = 'packet_verified')) AS commit_count,
        argMaxIf(payload_hash, (block_number, log_index), event_name = 'packet_verified') AS committed_payload_hash,
        maxIf(block_number, event_name = 'packet_verified') AS committed_block_number,
        argMaxIf(block_date_time, (block_number, log_index), event_name = 'packet_verified') AS committed_date_time,
        argMaxIf(transaction_hash, (block_number, log_index), event_name = 'packet_verified') AS committed_transaction_hash,
        countIf(event_name = 'packet_delivered') > 0 AS delivered,
        minIf(block_number, event_name = 'packet_delivered') AS delivered_block_number,
        argMinIf(block_date_time, (block_number, log_index), event_name = 'packet_delivered') AS delivered_date_time,
        argMinIf(transaction_hash, (block_number, log_index), event_name = 'packet_delivered') AS delivered_transaction_hash,
        groupArrayIf((block_number, payload_hash), event_name = 'lz_receive_alert') AS alerts,
        argMaxIf(executor, (block_number, log_index), event_name = 'lz_receive_alert') AS last_alert_executor,
        argMaxIf(reason, (block_number, log_index), event_name = 'lz_receive_alert') AS last_alert_reason,
        argMaxIf(
            event_name,
            (block_number, log_index),
            event_name IN ('packet_verified', 'packet_nilified', 'packet_burnt', 'inbound_nonce_skipped')
        ) AS last_control_event
    FROM {{ index .dep "{{transformation}}" "int_layerzero_packet_inbound_event" "helpers" "from" }} FINAL
    WHERE (receiver, src_eid, sender, nonce) GLOBAL IN (SELECT receiver, src_eid, sender, nonce FROM touched)
    GROUP BY receiver, src_eid, sender, nonce
),
verifications AS (
    SELECT
        receiver,
        src_eid,
        sender,
        nonce,
        groupUniqArray((dvn, payload_hash)) AS dvn_hashes,
        min(block_number) AS first_verified_block_number,
        argMin(block_date_time, (block_number, log_index)) AS first_verified_date_time
    FROM {{ index .dep "{{transformation}}" "int_layerzero_dvn_verification" "helpers" "from" }} FINAL
    WHERE dst_eid = 30101
        AND (receiver, src_eid, sender, nonce) GLOBAL IN (SELECT receiver, src_eid, sender, nonce FROM touched)
    GROUP BY receiver, src_eid, sender, nonce
),
attempts AS (
    SELECT
        receiver,
        src_eid,
        sender,
        nonce,
        toUInt32(uniqExact(transaction_hash, trace_address)) AS attempt_count,
        toUInt32(uniqExactIf((transaction_hash, trace_address), NOT succeeded)) AS failed_attempt_count,
        groupArrayIf((block_number, payload_hash), NOT succeeded) AS failed_attempts,
        groupUniqArrayIf(transaction_hash, succeeded) AS succeeded_transactions,
        argMaxIf(error, (block_number, internal_index), NOT succeeded) AS last_attempt_error
    FROM {{ index .dep "{{transformation}}" "int_layerzero_lz_receive_call" "helpers" "from" }} FINAL
    WHERE (receiver, src_eid, sender, nonce) GLOBAL IN (SELECT receiver, src_eid, sender, nonce FROM touched)
    GROUP BY receiver, src_eid, sender, nonce
),
packets AS (
    SELECT
        t.receiver AS receiver,
        t.src_eid AS src_eid,
        t.sender AS sender,
        t.nonce AS nonce,
        ifNull(e.commit_count, 0) AS commit_count,
        if(commit_count > 0, e.committed_payload_hash, NULL) AS payload_hash,
        if(commit_count > 0, e.committed_block_number, NULL) AS committed_block_number,
        if(commit_count > 0, e.committed_date_time, NULL) AS committed_date_time,
        if(commit_count > 0, e.committed_transaction_hash, NULL) AS committed_transaction_hash,
        ifNull(e.delivered, false) AS delivered,
        if(delivered, e.delivered_block_number, NULL) AS delivered_block_number,
        if(delivered, e.delivered_date_time, NULL) AS delivered_date_time,
        if(delivered, e.delivered_transaction_hash, NULL) AS delivered_transaction_hash,
        delivered AND has(a.succeeded_transactions, assumeNotNull(delivered_transaction_hash)) AS executed,
        e.alerts AS alerts,
        e.last_alert_executor AS last_alert_executor,
        e.last_alert_reason AS last_alert_reason,
        e.last_control_event AS last_control_event,
        v.dvn_hashes AS dvn_hashes,
        v.first_verified_block_number AS first_verified_block_number,
        v.first_verified_date_time AS first_verified_date_time,
        ifNull(a.attempt_count, 0) AS attempt_count,
        ifNull(a.failed_attempt_count, 0) AS failed_attempt_count,
        a.failed_attempts AS failed_attempts,
        a.last_attempt_error AS last_attempt_error
    FROM touched AS t
    GLOBAL LEFT JOIN endpoint AS e
        ON e.receiver = t.receiver AND e.src_eid = t.src_eid AND e.sender = t.sender AND e.nonce = t.nonce
    GLOBAL LEFT JOIN verifications AS v
        ON v.receiver = t.receiver AND v.src_eid = t.src_eid AND v.sender = t.sender AND v.nonce = t.nonce
    GLOBAL LEFT JOIN attempts AS a
        ON a.receiver = t.receiver AND a.src_eid = t.src_eid AND a.sender = t.sender AND a.nonce = t.nonce
    SETTINGS join_use_nulls = 1
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    receiver,
    src_eid,
    sender,
    nonce,
    concat('0x', lower(hex(keccak256(unhex(concat(
        leftPad(lower(hex(nonce)), 16, '0'),
        leftPad(lower(hex(src_eid)), 8, '0'),
        substring(sender, 3),
        '00007595',
        leftPad(substring(receiver, 3), 64, '0')
    )))))) AS guid,
    multiIf(
        delivered AND executed, 'delivered',
        delivered, 'cleared',
        last_control_event = 'packet_burnt', 'burnt',
        last_control_event = 'inbound_nonce_skipped', 'skipped',
        last_control_event = 'packet_nilified', 'nilified',
        commit_count > 0 AND (
            arrayExists(x -> x.1 >= assumeNotNull(committed_block_number) AND x.2 = payload_hash, alerts)
            OR arrayExists(x -> x.1 >= assumeNotNull(committed_block_number) AND x.2 = payload_hash, failed_attempts)
        ), 'failed',
        commit_count > 0, 'committed',
        length(dvn_hashes) > 0, 'verifying',
        'unverified'
    ) AS status,
    payload_hash,
    arraySort(arrayDistinct(arrayMap(x -> x.1, dvn_hashes))) AS verifiers,
    arraySort(arrayDistinct(arrayMap(x -> x.1, arrayFilter(x -> payload_hash IS NOT NULL AND x.2 = payload_hash, dvn_hashes)))) AS verified_dvns,
    arraySort(arrayDistinct(arrayMap(x -> x.1, arrayFilter(x -> payload_hash IS NOT NULL AND x.2 != payload_hash, dvn_hashes)))) AS conflicting_dvns,
    if(length(dvn_hashes) > 0, first_verified_block_number, NULL) AS first_verified_block_number,
    if(length(dvn_hashes) > 0, first_verified_date_time, NULL) AS first_verified_date_time,
    commit_count,
    committed_block_number,
    committed_date_time,
    committed_transaction_hash,
    delivered,
    executed,
    delivered_block_number,
    delivered_date_time,
    delivered_transaction_hash,
    attempt_count,
    failed_attempt_count,
    last_attempt_error,
    toUInt32(length(alerts)) AS alert_count,
    last_alert_executor,
    last_alert_reason
FROM packets
