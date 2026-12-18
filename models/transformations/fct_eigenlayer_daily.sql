---
table: fct_eigenlayer_daily
type: scheduled
schedule: "@every 1h"
tags:
  - execution
  - eigenlayer
dependencies:
  - "{{transformation}}.int_eigenlayer_pod"
  - "{{transformation}}.int_eigenlayer_pod_event"
  - "{{transformation}}.int_eigenlayer_staker_event"
  - "{{transformation}}.int_eigenlayer_operator_event"
  - "{{transformation}}.int_eigenlayer_slashing_event"
  - "{{transformation}}.fct_eigenlayer_validator"
---
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
-- Pods name validators by index up to v1.5.0 and by pubkey hash afterwards. A hash maps back to
-- its index through fct_eigenlayer_validator, and a hash it doesn't know stays its own validator.
hash_index AS (
    SELECT pubkey_hash, validator_index
    FROM {{ index .dep "{{transformation}}" "fct_eigenlayer_validator" "helpers" "from" }} FINAL
    WHERE pubkey_hash != ''
),
validator_events AS (
    SELECT
        e.pod_address AS pod,
        multiIf(
            e.validator_index IS NOT NULL, toString(assumeNotNull(e.validator_index)),
            h.pubkey_hash != '', toString(h.validator_index),
            e.pubkey_hash
        ) AS validator_key,
        e.event_name AS name,
        e.amount_gwei AS gwei,
        toDate(e.event_date_time) AS day,
        e.event_block_number AS block_number,
        e.log_index AS log
    FROM {{ index .dep "{{transformation}}" "int_eigenlayer_pod_event" "helpers" "from" }} AS e FINAL
    GLOBAL LEFT JOIN hash_index AS h ON e.pubkey_hash = h.pubkey_hash
    WHERE e.event_name IN ('validator_restaked', 'validator_withdrawn', 'full_withdrawal_redeemed', 'validator_balance_updated')
),
-- A withdrawn validator's restaked balance is 0. Each event changes the day's totals by its
-- difference from the validator's previous state, so a history that starts mid-way never goes below 0.
validator_deltas AS (
    SELECT
        day,
        multiIf(
            name = 'validator_restaked' AND NOT prev_restaked, 1,
            name IN ('validator_withdrawn', 'full_withdrawal_redeemed') AND prev_restaked, -1,
            0
        ) AS restaked_delta,
        toInt64(balance) - toInt64(prev_balance) AS balance_delta
    FROM (
        SELECT
            day,
            name,
            multiIf(
                name = 'validator_balance_updated', ifNull(gwei, 0),
                name IN ('validator_withdrawn', 'full_withdrawal_redeemed'), 0,
                prev_balance
            ) AS balance,
            lagInFrame(balance_after, 1, toUInt64(0)) OVER w AS prev_balance,
            lagInFrame(restaked_after, 1, false) OVER w AS prev_restaked
        FROM (
            SELECT
                *,
                -- Running state after each event, as seen by the next event of the same validator.
                ifNull(last_value(if(name = 'validator_balance_updated', ifNull(gwei, 0), if(name IN ('validator_withdrawn', 'full_withdrawal_redeemed'), toUInt64(0), NULL))) OVER w_running, 0) AS balance_after,
                ifNull(last_value(if(name = 'validator_restaked', true, if(name IN ('validator_withdrawn', 'full_withdrawal_redeemed'), false, NULL))) OVER w_running, false) AS restaked_after
            FROM validator_events
            WINDOW w_running AS (PARTITION BY pod, validator_key ORDER BY block_number, log ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
        )
        WINDOW w AS (PARTITION BY pod, validator_key ORDER BY block_number, log ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
    )
),
-- Registering as an operator delegates the operator to itself, which isn't counted.
staker_deltas AS (
    SELECT
        day,
        multiIf(
            name = 'staker_delegated', 1,
            prev_name = 'staker_delegated', -1,
            0
        ) AS delegated_delta
    FROM (
        SELECT
            toDate(event_date_time) AS day,
            event_name AS name,
            lagInFrame(event_name, 1, '') OVER (PARTITION BY staker ORDER BY event_block_number, log_index ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS prev_name
        FROM {{ index .dep "{{transformation}}" "int_eigenlayer_staker_event" "helpers" "from" }} FINAL
        WHERE event_name IN ('staker_delegated', 'staker_undelegated', 'staker_force_undelegated')
            AND NOT (event_name = 'staker_delegated' AND staker = operator)
    )
),
daily AS (
    SELECT day, sum(restaked_delta) AS restaked, sum(balance_delta) AS balance, 0 AS pods, 0 AS delegated, 0 AS operators, 0 AS slashings
    FROM validator_deltas GROUP BY day
    UNION ALL
    SELECT toDate(event_date_time), 0, 0, count(), 0, 0, 0
    FROM {{ index .dep "{{transformation}}" "int_eigenlayer_pod" "helpers" "from" }} FINAL
    GROUP BY toDate(event_date_time)
    UNION ALL
    SELECT day, 0, 0, 0, sum(delegated_delta), 0, 0
    FROM staker_deltas GROUP BY day
    UNION ALL
    SELECT day, 0, 0, 0, 0, count(), 0
    FROM (
        SELECT operator, toDate(min(event_date_time)) AS day
        FROM {{ index .dep "{{transformation}}" "int_eigenlayer_operator_event" "helpers" "from" }} FINAL
        WHERE event_name = 'operator_registered'
        GROUP BY operator
    )
    GROUP BY day
    UNION ALL
    SELECT toDate(event_date_time), 0, 0, 0, 0, 0, uniqExact(transaction_hash, log_index)
    FROM {{ index .dep "{{transformation}}" "int_eigenlayer_slashing_event" "helpers" "from" }} FINAL
    WHERE event_name = 'operator_slashed'
    GROUP BY toDate(event_date_time)
),
-- Days end at the last day both the pod event and the staker event sources have reached, as both have events
-- every day, so totals stop where the data does. Pod events depend on int_eigenlayer_pod, so pods are covered
-- at least that far. least() skips NULL, so an empty source sets no limit, and with both empty the days end at
-- the last day of the other sources.
days AS (
    SELECT addDays(first_day, number) AS day
    FROM (
        SELECT
            (SELECT min(day) FROM daily) AS first_day,
            coalesce(
                least(
                    (SELECT toDate(maxOrNull(event_date_time)) FROM {{ index .dep "{{transformation}}" "int_eigenlayer_pod_event" "helpers" "from" }}),
                    (SELECT toDate(maxOrNull(event_date_time)) FROM {{ index .dep "{{transformation}}" "int_eigenlayer_staker_event" "helpers" "from" }})
                ),
                (SELECT max(day) FROM daily)
            ) AS last_day
    )
    ARRAY JOIN range(toUInt64(greatest(0, dateDiff('day', first_day, last_day) + 1))) AS number
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    d.day AS day_start_date,
    toUInt32(sum(sum(ifNull(t.restaked, 0))) OVER running) AS restaked_validator_count,
    toUInt64(sum(sum(ifNull(t.balance, 0))) OVER running) AS restaked_balance_gwei,
    toUInt32(sum(sum(ifNull(t.pods, 0))) OVER running) AS pod_count,
    toUInt32(sum(sum(ifNull(t.delegated, 0))) OVER running) AS delegated_staker_count,
    toUInt32(sum(sum(ifNull(t.operators, 0))) OVER running) AS operator_count,
    toUInt32(sum(ifNull(t.slashings, 0))) AS slashing_count
FROM days AS d
GLOBAL LEFT JOIN daily AS t ON d.day = t.day
GROUP BY d.day
WINDOW running AS (ORDER BY d.day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW);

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
