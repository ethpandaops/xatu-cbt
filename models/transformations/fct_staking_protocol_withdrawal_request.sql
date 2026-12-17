---
table: fct_staking_protocol_withdrawal_request
type: scheduled
schedule: "@every 1h"
tags:
  - staking
dependencies:
  - "{{transformation}}.int_lido_withdrawal_queue_event"
  - "{{transformation}}.int_etherfi_withdrawal_event"
---
-- One branch per queue, each producing the same columns. A queue that finalizes every request up to an ID
-- (Lido, ether.fi WithdrawRequestNFT) takes the first finalization whose bound reaches the request.
-- A queue that finalizes requests one by one (ether.fi PriorityWithdrawalQueue) takes the request's own.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
lido_events AS (
    SELECT event_name, request_id_from, request_id_to, owner, steth_amount_wei, shares, eth_amount_wei,
           event_block_number, event_date_time, transaction_hash
    FROM {{ index .dep "{{transformation}}" "int_lido_withdrawal_queue_event" "helpers" "from" }} FINAL
),
lido_bounds AS (
    SELECT 1 AS k, request_id_to AS bound, min(event_date_time) AS finalized_date_time
    FROM lido_events WHERE event_name = 'finalized'
    GROUP BY bound
),
lido_claims AS (
    SELECT request_id_from AS id, min(event_date_time) AS claimed_date_time, any(eth_amount_wei) AS claimed_eth_wei
    FROM lido_events WHERE event_name = 'claimed'
    GROUP BY id
),
lido AS (
    SELECT
        'lido' AS protocol,
        'withdrawal_queue' AS queue,
        toString(r.request_id_from) AS request_id,
        'steth' AS token,
        r.owner AS account,
        r.steth_amount_wei AS requested_amount_wei,
        r.shares AS requested_shares,
        r.event_block_number AS requested_block_number,
        r.event_date_time AS requested_date_time,
        f.finalized_date_time AS finalized_date_time,
        c.claimed_date_time AS claimed_date_time,
        c.claimed_eth_wei AS claimed_eth_wei,
        CAST(NULL AS Nullable(DateTime)) AS removed_date_time,
        '' AS removed_status,
        r.transaction_hash AS transaction_hash
    FROM (SELECT *, 1 AS k FROM lido_events WHERE event_name = 'requested') AS r
    GLOBAL ASOF LEFT JOIN lido_bounds AS f ON r.k = f.k AND r.request_id_from <= f.bound
    GLOBAL LEFT JOIN lido_claims AS c ON c.id = r.request_id_from
),
etherfi_events AS (
    SELECT event_name, withdrawal_path, request_id, account, eeth_amount_wei, eeth_shares, eth_amount_wei,
           event_block_number, log_index, event_date_time, transaction_hash
    FROM {{ index .dep "{{transformation}}" "int_etherfi_withdrawal_event" "helpers" "from" }} FINAL
    WHERE withdrawal_path IN ('withdraw_request_nft', 'priority_queue')
),
etherfi_bounds AS (
    -- The NFT request ID is a decimal string and the finalized row carries the highest finalized ID.
    SELECT 1 AS k, toUInt64(request_id) AS bound, min(event_date_time) AS finalized_date_time
    FROM etherfi_events
    WHERE withdrawal_path = 'withdraw_request_nft' AND event_name = 'finalized'
    GROUP BY bound
),
etherfi_by_request AS (
    SELECT
        withdrawal_path,
        request_id,
        minIf(event_date_time, event_name = 'finalized') AS own_finalized,
        countIf(event_name = 'finalized') > 0 AS has_own_finalized,
        minIf(event_date_time, event_name = 'claimed') AS claimed,
        countIf(event_name = 'claimed') > 0 AS has_claim,
        sumIf(eth_amount_wei, event_name = 'claimed') AS claimed_eth_wei,
        argMaxIf(event_name, (event_block_number, log_index),
                 event_name IN ('cancelled', 'invalidated', 'validated', 'seized')) AS last_change,
        argMaxIf(event_date_time, (event_block_number, log_index),
                 event_name IN ('cancelled', 'invalidated', 'validated', 'seized')) AS last_change_date_time
    FROM etherfi_events
    WHERE event_name != 'requested'
    GROUP BY withdrawal_path, request_id
),
etherfi AS (
    SELECT
        'etherfi' AS protocol,
        r.withdrawal_path AS queue,
        r.request_id AS request_id,
        'eeth' AS token,
        r.account AS account,
        r.eeth_amount_wei AS requested_amount_wei,
        r.eeth_shares AS requested_shares,
        r.event_block_number AS requested_block_number,
        r.event_date_time AS requested_date_time,
        multiIf(
            r.withdrawal_path = 'withdraw_request_nft', f.finalized_date_time,
            r.withdrawal_path = 'priority_queue' AND ifNull(s.has_own_finalized, false), toNullable(s.own_finalized),
            NULL
        ) AS finalized_date_time,
        if(ifNull(s.has_claim, false), toNullable(s.claimed), NULL) AS claimed_date_time,
        if(ifNull(s.has_claim, false), toNullable(s.claimed_eth_wei), NULL) AS claimed_eth_wei,
        if(ifNull(s.last_change, '') IN ('cancelled', 'invalidated', 'seized'), toNullable(s.last_change_date_time), NULL) AS removed_date_time,
        if(ifNull(s.last_change, '') IN ('cancelled', 'invalidated', 'seized'), assumeNotNull(s.last_change), '') AS removed_status,
        r.transaction_hash AS transaction_hash
    FROM (
        SELECT *, 1 AS k, if(withdrawal_path = 'withdraw_request_nft', toUInt64(request_id), 0) AS nft_id
        FROM etherfi_events WHERE event_name = 'requested'
    ) AS r
    GLOBAL ASOF LEFT JOIN etherfi_bounds AS f ON r.k = f.k AND r.nft_id <= f.bound
    GLOBAL LEFT JOIN etherfi_by_request AS s ON s.withdrawal_path = r.withdrawal_path AND s.request_id = r.request_id
),
requests AS (
    SELECT * FROM lido
    UNION ALL
    SELECT * FROM etherfi
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    protocol,
    queue,
    request_id,
    token,
    account,
    requested_amount_wei,
    requested_shares,
    requested_block_number,
    requested_date_time,
    effective_finalized_date_time AS finalized_date_time,
    effective_claimed_date_time AS claimed_date_time,
    if(removed_status = '', claimed_eth_wei, NULL) AS claimed_eth_wei,
    multiIf(
        removed_status != '', removed_status,
        effective_claimed_date_time IS NOT NULL, 'claimed',
        effective_finalized_date_time IS NOT NULL, 'finalized',
        'pending'
    ) AS status,
    if(effective_finalized_date_time IS NOT NULL, effective_finalized_date_time, removed_date_time) AS closed_date_time,
    transaction_hash
FROM (
    -- A request removed before a finalization reached it was never finalized, and a removed request is never
    -- paid out: seizing an ether.fi NFT request emits its claim event, but the ETH goes to the protocol.
    SELECT
        *,
        if(removed_date_time < finalized_date_time, NULL, finalized_date_time) AS effective_finalized_date_time,
        if(removed_status = '', claimed_date_time, NULL) AS effective_claimed_date_time
    FROM requests
)
SETTINGS join_use_nulls = 1;

DELETE FROM
  `{{ .self.database }}`.`{{ .self.table }}{{ if .clickhouse.cluster }}{{ .clickhouse.local_suffix }}{{ end }}`
{{ if .clickhouse.cluster }}
  ON CLUSTER '{{ .clickhouse.cluster }}'
{{ end }}
WHERE updated_date_time != fromUnixTimestamp({{ .task.start }})
{{ if .clickhouse.cluster }}
-- Finish the ON CLUSTER task without waiting for every replica, so a replica that is down can't leave it stuck in the DDL queue
SETTINGS lightweight_deletes_sync = 0
{{ end }};
