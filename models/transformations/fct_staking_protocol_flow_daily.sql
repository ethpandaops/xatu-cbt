---
table: fct_staking_protocol_flow_daily
type: scheduled
schedule: "@every 1h"
tags:
  - daily
  - staking
dependencies:
  - "{{transformation}}.int_lido_deposit"
  - "{{transformation}}.int_etherfi_deposit"
  - "{{transformation}}.int_etherfi_liquifier_deposit"
  - "{{transformation}}.int_etherfi_withdrawal_event"
  - "{{transformation}}.int_rocketpool_reth_event"
  - "{{transformation}}.fct_staking_protocol_withdrawal_request"
---
-- Deposits and instant payouts take one branch per protocol. Queued withdrawals come from
-- fct_staking_protocol_withdrawal_request, so a queue added there is counted here too. Requested and
-- finalized amounts are in the queue's token, worth about one ETH each. Deposits and claimed amounts are
-- ETH, and instant payouts (rETH burns, ether.fi redemptions in ETH) count as claimed. ether.fi counts
-- Liquifier deposits of stETH at their ETH value, which Lido also counted when that stETH was minted, so they
-- are also reported on their own. rETH deposits are net of Rocket Pool's deposit fee.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
flows AS (
    SELECT 'lido' AS protocol, 'deposit' AS flow, amount_wei, event_date_time
    FROM {{ index .dep "{{transformation}}" "int_lido_deposit" "helpers" "from" }} FINAL
    UNION ALL
    SELECT 'etherfi', 'deposit', amount_wei, event_date_time
    FROM {{ index .dep "{{transformation}}" "int_etherfi_deposit" "helpers" "from" }} FINAL
    UNION ALL
    SELECT 'etherfi', 'lst_deposit', eeth_amount_wei, event_date_time
    FROM {{ index .dep "{{transformation}}" "int_etherfi_liquifier_deposit" "helpers" "from" }} FINAL
    UNION ALL
    SELECT 'etherfi', 'claimed', eth_amount_wei, event_date_time
    FROM {{ index .dep "{{transformation}}" "int_etherfi_withdrawal_event" "helpers" "from" }} FINAL
    WHERE (withdrawal_path = 'instant_redemption' AND event_name = 'redeemed' AND output_token = '0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee')
       OR (withdrawal_path = 'liquidity_pool' AND event_name = 'withdrawn')
    UNION ALL
    SELECT 'rocketpool', if(event_name = 'minted', 'deposit', 'claimed'), eth_amount_wei, event_date_time
    FROM {{ index .dep "{{transformation}}" "int_rocketpool_reth_event" "helpers" "from" }} FINAL
    UNION ALL
    SELECT protocol, 'requested', requested_amount_wei, requested_date_time
    FROM {{ index .dep "{{transformation}}" "fct_staking_protocol_withdrawal_request" "helpers" "from" }} FINAL
    UNION ALL
    SELECT protocol, 'finalized', requested_amount_wei, assumeNotNull(finalized_date_time)
    FROM {{ index .dep "{{transformation}}" "fct_staking_protocol_withdrawal_request" "helpers" "from" }} FINAL
    WHERE finalized_date_time IS NOT NULL
    UNION ALL
    SELECT protocol, 'claimed', assumeNotNull(claimed_eth_wei), assumeNotNull(claimed_date_time)
    FROM {{ index .dep "{{transformation}}" "fct_staking_protocol_withdrawal_request" "helpers" "from" }} FINAL
    WHERE claimed_date_time IS NOT NULL
),
per_day AS (
    SELECT
        protocol,
        toDate(event_date_time) AS day,
        toUInt32(countIf(flow = 'deposit')) AS deposit_count,
        sumIf(amount_wei, flow = 'deposit') AS deposited_wei,
        sumIf(amount_wei, flow = 'lst_deposit') AS deposited_from_lst_wei,
        toUInt32(countIf(flow = 'requested')) AS withdrawal_requested_count,
        sumIf(amount_wei, flow = 'requested') AS withdrawal_requested_wei,
        toUInt32(countIf(flow = 'finalized')) AS withdrawal_finalized_count,
        sumIf(amount_wei, flow = 'finalized') AS withdrawal_finalized_wei,
        toUInt32(countIf(flow = 'claimed')) AS withdrawal_claimed_count,
        sumIf(amount_wei, flow = 'claimed') AS withdrawal_claimed_wei
    FROM flows
    GROUP BY protocol, day
),
-- A protocol's days end at its latest flow, so they stop where its sources do.
days AS (
    SELECT protocol, toDate(arrayJoin(range(toUInt32(first_day), toUInt32(last_day) + 1))) AS day
    FROM (SELECT protocol, min(day) AS first_day, max(day) AS last_day FROM per_day GROUP BY protocol)
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    d.day AS day_start_date,
    d.protocol AS protocol,
    ifNull(p.deposit_count, 0) AS deposit_count,
    ifNull(p.deposited_wei, toUInt256(0)) AS deposited_wei,
    ifNull(p.deposited_from_lst_wei, toUInt256(0)) AS deposited_from_lst_wei,
    ifNull(p.withdrawal_requested_count, 0) AS withdrawal_requested_count,
    ifNull(p.withdrawal_requested_wei, toUInt256(0)) AS withdrawal_requested_wei,
    ifNull(p.withdrawal_finalized_count, 0) AS withdrawal_finalized_count,
    ifNull(p.withdrawal_finalized_wei, toUInt256(0)) AS withdrawal_finalized_wei,
    ifNull(p.withdrawal_claimed_count, 0) AS withdrawal_claimed_count,
    ifNull(p.withdrawal_claimed_wei, toUInt256(0)) AS withdrawal_claimed_wei,
    toInt256(ifNull(p.deposited_wei, toUInt256(0))) - toInt256(ifNull(p.withdrawal_claimed_wei, toUInt256(0))) AS net_flow_wei
FROM days AS d
GLOBAL LEFT JOIN per_day AS p ON p.protocol = d.protocol AND p.day = d.day
SETTINGS join_use_nulls = 1;

DELETE FROM
  `{{ .self.database }}`.`{{ .self.table }}{{ if .clickhouse.cluster }}{{ .clickhouse.local_suffix }}{{ end }}`
{{ if .clickhouse.cluster }}
  ON CLUSTER '{{ .clickhouse.cluster }}'
{{ end }}
WHERE updated_date_time < fromUnixTimestamp({{ .task.start }})
{{ if .clickhouse.cluster }}
-- Finish the ON CLUSTER task without waiting for every replica, so a replica that is down can't leave it stuck in the DDL queue
SETTINGS lightweight_deletes_sync = 0
{{ end }};
