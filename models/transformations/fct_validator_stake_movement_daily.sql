---
table: fct_validator_stake_movement_daily
type: incremental
interval:
  type: slot
  max: 604800
fill:
  buffer: 7200
limits:
  min: 1738195200
schedules:
  forwardfill: "@every 1h"
  backfill: "@every 30s"
tags:
  - daily
  - validator
dependencies:
  - "{{external}}.canonical_beacon_validators"
  - "{{transformation}}.fct_validator_balance_daily"
  - "{{transformation}}.fct_validator_event"
  - "{{transformation}}.fct_validator_operation_daily"
---
-- Active stake at the end of each day, what was deposited, started to exit and was
-- asked to be consolidated out of validators under 64 ETH that day, and what the
-- validators activated on the day and on each of the 14 days before it hold by then,
-- as deposits top many of them up only later. Each run rewrites every day it touches.
--
-- Deposits are the totals of fct_validator_operation_daily. Exits are counted here as
-- in fct_validator_exit_by_entity_daily, which only starts at Electra. A validator counts as
-- activated on the first day it isn't pending at the end of. dim_validator would say
-- when, but it runs hours behind and has no history of its own to start from.
--
-- The snapshot of a day is the start of its last epoch, as in
-- fct_validator_balance_daily. Requests count from the snapshot of the day before to
-- the day's own, so they add up over any days.
--
-- The model stays two hours behind (fill.buffer), as the balances and events of a day
-- are written after it. History starts 14 weeks before Electra on mainnet, when
-- validators could first hold more than 32 ETH, so a quarter of activations is there
-- from the start.
--
-- CBT only checks that dependencies cover the interval, and what is written is not revisited.
-- Validators would count as activated on the first day there is, so this fails the task, and CBT
-- retries it, until no day from 15 before is missing, or from the day before for events. The first
-- validators have a balance every day, and withdrawals make events every day.
WITH
    greatest(toDate(fromUnixTimestamp({{ .bounds.start }})) - 15, toDate(fromUnixTimestamp({{ .env.GENESIS_TIMESTAMP }}))) AS first_day,
    greatest(toDate(fromUnixTimestamp({{ .bounds.start }})) - 1, toDate(fromUnixTimestamp({{ .env.GENESIS_TIMESTAMP }}))) AS first_event_day,
    toDate(fromUnixTimestamp({{ .bounds.end }})) AS last_day
SELECT throwIf(
    (
        SELECT uniqExact(day_start_date)
        FROM {{ index .dep "{{transformation}}" "fct_validator_balance_daily" "helpers" "from" }}
        WHERE validator_index < 100
          AND day_start_date BETWEEN first_day AND last_day
    ) < dateDiff('day', first_day, last_day) + 1
    OR (
        SELECT uniqExact(toDate(slot_start_date_time))
        FROM {{ index .dep "{{transformation}}" "fct_validator_event" "helpers" "from" }}
        WHERE slot_start_date_time >= toDateTime(first_event_day)
          AND slot_start_date_time < toDateTime(last_day + 1)
    ) < dateDiff('day', first_event_day, last_day) + 1,
    'balances from 15 days before the interval or events from the day before miss a day'
);
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    days AS (
        SELECT toDate(fromUnixTimestamp({{ .bounds.start }})) + number AS day_start_date
        FROM numbers(toUInt64(dateDiff('day', toDate(fromUnixTimestamp({{ .bounds.start }})), toDate(fromUnixTimestamp({{ .bounds.end }}))) + 1))
    ),
    active AS (
        SELECT day_start_date, count() AS validators, sum(ifNull(effective_balance, 0)) AS effective_balance
        FROM {{ index .dep "{{transformation}}" "fct_validator_balance_daily" "helpers" "from" }} FINAL
        WHERE day_start_date BETWEEN toDate(fromUnixTimestamp({{ .bounds.start }})) AND toDate(fromUnixTimestamp({{ .bounds.end }}))
          AND status IN ('active_ongoing', 'active_exiting', 'active_slashed')
        GROUP BY day_start_date
    ),
    deposited AS (
        SELECT day_start_date, sum(ifNull(amount, 0)) AS amount
        FROM {{ index .dep "{{transformation}}" "fct_validator_operation_daily" "helpers" "from" }} FINAL
        WHERE day_start_date BETWEEN toDate(fromUnixTimestamp({{ .bounds.start }})) AND toDate(fromUnixTimestamp({{ .bounds.end }}))
          AND operation IN ('deposit', 'top_up')
        GROUP BY day_start_date
    ),
    -- A validator starts to exit once, by a signed exit or a request, or both in a block
    exits AS (
        SELECT validator_index, min(epoch_start_date_time) AS exit_started_epoch_time, toDate(min(slot_start_date_time)) AS exit_day
        FROM {{ index .dep "{{transformation}}" "fct_validator_event" "helpers" "from" }} FINAL
        WHERE event_type IN ('voluntary_exit', 'exit_request')
          AND slot_start_date_time >= toDateTime(toDate(fromUnixTimestamp({{ .bounds.start }})))
          AND slot_start_date_time < toDateTime(toDate(fromUnixTimestamp({{ .bounds.end }}))) + INTERVAL 1 DAY
        GROUP BY validator_index
    ),
    exited AS (
        SELECT e.exit_day AS day_start_date, sum(ifNull(s.effective_balance, 0)) AS effective_balance
        FROM exits AS e
        GLOBAL INNER JOIN (
            SELECT epoch_start_date_time, `index` AS validator_index, effective_balance
            FROM {{ index .dep "{{external}}" "canonical_beacon_validators" "helpers" "from" }} FINAL
            WHERE meta_network_name = '{{ .env.NETWORK }}'
              AND (epoch_start_date_time, `index`) GLOBAL IN (SELECT exit_started_epoch_time, validator_index FROM exits)
        ) AS s ON s.epoch_start_date_time = e.exit_started_epoch_time AND s.validator_index = e.validator_index
        GROUP BY day_start_date
    ),
    -- A validator consolidates once, so its first request is its only one. A request
    -- after the first block of a day's last epoch belongs to the next day's snapshot
    sources AS (
        SELECT
            validator_index,
            toDate(min(slot_start_date_time)) AS source_day,
            toDate(fromUnixTimestamp({{ .env.GENESIS_TIMESTAMP }} + intDiv(min(slot) + 31, 32) * 384)) AS snapshot_day
        FROM {{ index .dep "{{transformation}}" "fct_validator_event" "helpers" "from" }} FINAL
        WHERE event_type = 'consolidation_source'
          AND slot_start_date_time >= toDateTime(toDate(fromUnixTimestamp({{ .bounds.start }}))) - INTERVAL 1 DAY
          AND slot_start_date_time < toDateTime(toDate(fromUnixTimestamp({{ .bounds.end }}))) + INTERVAL 1 DAY
        GROUP BY validator_index
    ),
    requested AS (
        SELECT s.snapshot_day AS day_start_date, sum(b.effective_balance) AS effective_balance
        FROM sources AS s
        GLOBAL INNER JOIN (
            SELECT day_start_date, validator_index, ifNull(effective_balance, 0) AS effective_balance
            FROM {{ index .dep "{{transformation}}" "fct_validator_balance_daily" "helpers" "from" }} FINAL
            WHERE day_start_date >= toDate(fromUnixTimestamp({{ .bounds.start }})) - 1
              AND day_start_date <= toDate(fromUnixTimestamp({{ .bounds.end }}))
              AND validator_index GLOBAL IN (SELECT validator_index FROM sources)
        ) AS b ON b.validator_index = s.validator_index AND b.day_start_date = s.source_day
        WHERE b.effective_balance < 64000000000
        GROUP BY day_start_date
    ),
    activated AS (
        SELECT validator_index, min(day_start_date) AS activation_day
        FROM {{ index .dep "{{transformation}}" "fct_validator_balance_daily" "helpers" "from" }} FINAL
        WHERE day_start_date BETWEEN toDate(fromUnixTimestamp({{ .bounds.start }})) - 15 AND toDate(fromUnixTimestamp({{ .bounds.end }}))
          AND status NOT IN ('pending_initialized', 'pending_queued')
        GROUP BY validator_index
        HAVING activation_day > toDate(fromUnixTimestamp({{ .bounds.start }})) - 15
    ),
    grown AS (
        SELECT
            b.day_start_date AS day_start_date,
            toUInt8(dateDiff('day', a.activation_day, b.day_start_date)) AS days_ago,
            sum(b.effective_balance) AS effective_balance,
            sumIf(b.effective_balance, b.effective_balance >= 1024000000000) AS large_effective_balance
        FROM activated AS a
        GLOBAL INNER JOIN (
            SELECT day_start_date, validator_index, ifNull(effective_balance, 0) AS effective_balance
            FROM {{ index .dep "{{transformation}}" "fct_validator_balance_daily" "helpers" "from" }} FINAL
            WHERE day_start_date BETWEEN toDate(fromUnixTimestamp({{ .bounds.start }})) AND toDate(fromUnixTimestamp({{ .bounds.end }}))
              AND validator_index GLOBAL IN (SELECT validator_index FROM activated)
        ) AS b ON b.validator_index = a.validator_index
        WHERE b.day_start_date BETWEEN a.activation_day AND a.activation_day + 14
        GROUP BY day_start_date, days_ago
    ),
    growth AS (
        SELECT
            day_start_date,
            sumMap(map(days_ago, effective_balance)) AS effective_balances,
            sumMap(map(days_ago, large_effective_balance)) AS large_effective_balances
        FROM grown
        GROUP BY day_start_date
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    d.day_start_date AS day_start_date,
    toUInt32(ac.validators) AS active_validator_count,
    toUInt64(ac.effective_balance) AS active_effective_balance,
    toUInt64(de.amount) AS deposit_amount,
    toUInt64(ex.effective_balance) AS exit_effective_balance,
    toUInt64(r.effective_balance) AS requested_consolidation_effective_balance,
    arrayMap(days_ago -> toUInt64(g.effective_balances[toUInt8(days_ago)]), range(15)) AS activated_effective_balances,
    arrayMap(days_ago -> toUInt64(g.large_effective_balances[toUInt8(days_ago)]), range(15)) AS activated_large_effective_balances
FROM days AS d
GLOBAL INNER JOIN active AS ac ON ac.day_start_date = d.day_start_date
GLOBAL LEFT JOIN deposited AS de ON de.day_start_date = d.day_start_date
GLOBAL LEFT JOIN exited AS ex ON ex.day_start_date = d.day_start_date
GLOBAL LEFT JOIN requested AS r ON r.day_start_date = d.day_start_date
GLOBAL LEFT JOIN growth AS g ON g.day_start_date = d.day_start_date
SETTINGS join_use_nulls = 0, parallel_distributed_insert_select = 0
