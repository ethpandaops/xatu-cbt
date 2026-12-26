---
table: fct_validator_consolidation_uptake_by_entity_daily
type: incremental
interval:
  type: slot
  max: 604800
fill:
  buffer: 2512800
limits:
  min: 1746612311
schedules:
  forwardfill: "@every 1h"
  backfill: "@every 30s"
tags:
  - daily
  - validator
  - consolidation
  - entity
dependencies:
  - "{{transformation}}.fct_validator_balance_daily"
  - "{{transformation}}.fct_validator_event"
  - "{{transformation}}.dim_validator_attribution"
---
-- How much stake each entity could still consolidate at the end of a day, and how
-- much it asked to consolidate over the 28 days after, by the organisation and
-- operator organisation of the current row of dim_validator_attribution, 'unknown'
-- without one. Each run rewrites every day it touches, and entities stored for those
-- days that the rewrite no longer produces are written as zero.
--
-- The snapshot of a day is the start of its last epoch, as in
-- fct_validator_balance_daily, so an operation counts as made by then when its slot
-- is at or before that epoch's first one. Requests of the 28 days run from there to
-- the same point 28 days later, so consecutive 28 days share none.
--
-- Validators can be consolidated together when they are active, haven't asked to
-- exit or consolidate, no longer have 0x00 credentials and share a withdrawal
-- address and attribution with another such validator. Only those under 512 ETH
-- count, and only where they average under 64 ETH, which leaves out groups that
-- are mostly consolidated already. Requests and queued sources count when the source
-- itself holds under 64 ETH.
--
-- The model stays 29 days and 2 hours behind (fill.buffer), so the 28 days are over and the
-- balances and events up to their end are written. History starts at Electra on
-- mainnet, when validators could first be consolidated.
-- Withdrawal addresses and credential types come from dim_validator, which is no
-- dependency: it only fills forward, and would hold back all of the history.
SELECT throwIf(
    (SELECT count() FROM `{{ .self.database }}`.`dim_validator` WHERE epoch_start_date_time >= fromUnixTimestamp({{ .bounds.end }})) = 0,
    'dim_validator has not reached the end of the interval'
);
-- CBT only checks that dependencies cover the interval, and what is written is not revisited.
-- The 28 days end after the interval, requests still in the queue can be as old as Electra, first
-- live on Sepolia, and credential changes matter up to the state in dim_validator. So this fails
-- the task, and CBT retries it, until no day of those is missing. The first validators have a
-- balance every day, and withdrawals make events every day. A day of balances is only complete once
-- the next one has started.
WITH
    toDate(fromUnixTimestamp({{ .bounds.start }})) AS first_day,
    toDate(fromUnixTimestamp({{ .bounds.end }})) + 28 AS last_day,
    greatest(toDate('2025-03-05'), toDate(fromUnixTimestamp({{ .env.GENESIS_TIMESTAMP }}))) AS first_event_day,
    greatest(toDateTime(last_day + 1), (SELECT max(epoch_start_date_time) FROM `{{ .self.database }}`.`dim_validator`)) AS events_until
SELECT throwIf(
    (
        SELECT uniqExact(day_start_date)
        FROM {{ index .dep "{{transformation}}" "fct_validator_balance_daily" "helpers" "from" }}
        WHERE validator_index < 100
          AND day_start_date BETWEEN first_day AND last_day + 1
    ) < dateDiff('day', first_day, last_day + 1) + 1
    OR (
        SELECT uniqExact(toDate(slot_start_date_time))
        FROM {{ index .dep "{{transformation}}" "fct_validator_event" "helpers" "from" }}
        WHERE slot_start_date_time >= toDateTime(first_event_day)
          AND slot_start_date_time < toDateTime(toDate(events_until) + 1)
    ) < dateDiff('day', first_event_day, toDate(events_until)) + 1
    OR (
        SELECT max(slot_start_date_time)
        FROM {{ index .dep "{{transformation}}" "fct_validator_event" "helpers" "from" }}
        WHERE slot_start_date_time >= toDateTime(last_day)
    ) < events_until,
    'balances up to the end of the 28 days or events since Electra miss a day'
);
{{ if eq .env.NETWORK (or .env.STAKALYTICS_NETWORK "mainnet") }}
-- On the Stakalytics network, fail until dim_validator_attribution has run, so a fresh deployment retries instead of storing unknown.
SELECT throwIf((SELECT count() FROM {{ index .dep "{{transformation}}" "dim_validator_attribution" "helpers" "from" }}) = 0, 'dim_validator_attribution is empty');
{{ end }}
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    days AS (
        SELECT
            toDate(fromUnixTimestamp({{ .bounds.start }})) + number AS day_start_date,
            toUInt32(intDiv(toUnixTimestamp(toDateTime(day_start_date)) + 86399 - {{ .env.GENESIS_TIMESTAMP }}, 384)) AS snapshot_epoch
        FROM numbers(toUInt64(dateDiff('day', toDate(fromUnixTimestamp({{ .bounds.start }})), toDate(fromUnixTimestamp({{ .bounds.end }}))) + 1))
    ),
    -- A validator consolidates once, so its first request is its only one
    sources AS (
        SELECT validator_index, min(slot) AS source_slot, toDate(min(slot_start_date_time)) AS source_day
        FROM {{ index .dep "{{transformation}}" "fct_validator_event" "helpers" "from" }} FINAL
        WHERE event_type = 'consolidation_source'
          AND slot_start_date_time < toDateTime(toDate(fromUnixTimestamp({{ .bounds.end }}))) + INTERVAL 29 DAY
        GROUP BY validator_index
    ),
    credentials_set AS (
        SELECT validator_index, max(slot) AS credentials_slot
        FROM {{ index .dep "{{transformation}}" "fct_validator_event" "helpers" "from" }} FINAL
        WHERE event_type = 'bls_to_execution_change'
          AND slot_start_date_time >= toDateTime(toDate(fromUnixTimestamp({{ .bounds.start }})))
        GROUP BY validator_index
    ),
    attribution AS (
        SELECT
            validator_index, organisation, operator_organisation,
            cityHash64(allocator, operator, principal, custodian) AS other_roles
        FROM {{ index .dep "{{transformation}}" "dim_validator_attribution" "helpers" "from" }} FINAL
        WHERE to_epoch IS NULL
    ),
    members AS (
        SELECT
            b.day_start_date AS day_start_date,
            v.withdrawal_address AS withdrawal_address,
            ifNull(nullIf(a.organisation, ''), 'unknown') AS organisation,
            ifNull(nullIf(a.operator_organisation, ''), 'unknown') AS operator_organisation,
            a.other_roles AS other_roles,
            b.effective_balance AS effective_balance,
            b.status = 'active_ongoing' AS can_consolidate,
            b.status != 'active_ongoing' AND s.source_slot <= d.snapshot_epoch * 32 AS is_queued
        FROM (
            SELECT day_start_date, validator_index, status, ifNull(effective_balance, 0) AS effective_balance
            FROM {{ index .dep "{{transformation}}" "fct_validator_balance_daily" "helpers" "from" }} FINAL
            WHERE day_start_date BETWEEN toDate(fromUnixTimestamp({{ .bounds.start }})) AND toDate(fromUnixTimestamp({{ .bounds.end }}))
              AND (
                status = 'active_ongoing'
                OR (status IN ('active_exiting', 'exited_unslashed') AND validator_index GLOBAL IN (SELECT validator_index FROM sources))
              )
        ) AS b
        GLOBAL INNER JOIN days AS d ON d.day_start_date = b.day_start_date
        GLOBAL INNER JOIN (
            SELECT validator_index, withdrawal_address
            FROM `{{ .self.database }}`.`dim_validator` FINAL
            WHERE credential_type != '0x00'
        ) AS v ON v.validator_index = b.validator_index
        GLOBAL LEFT JOIN attribution AS a ON a.validator_index = b.validator_index
        GLOBAL LEFT JOIN sources AS s ON s.validator_index = b.validator_index
        GLOBAL LEFT JOIN credentials_set AS c ON c.validator_index = b.validator_index
        WHERE c.credentials_slot IS NULL OR c.credentials_slot <= d.snapshot_epoch * 32
    ),
    groups AS (
        SELECT
            day_start_date, organisation, operator_organisation,
            countIf(can_consolidate) AS validators,
            countIf(can_consolidate AND effective_balance < 512000000000) AS small_validators,
            sumIf(effective_balance, can_consolidate AND effective_balance < 512000000000) AS small_effective_balance,
            sumIf(effective_balance, is_queued AND effective_balance < 64000000000) AS queued_effective_balance
        FROM members
        GROUP BY day_start_date, withdrawal_address, organisation, operator_organisation, other_roles
    ),
    -- What each source held at the end of the day it asked, before the queue moves it
    requests AS (
        SELECT
            s.source_slot AS source_slot,
            ifNull(nullIf(a.organisation, ''), 'unknown') AS organisation,
            ifNull(nullIf(a.operator_organisation, ''), 'unknown') AS operator_organisation,
            b.effective_balance AS effective_balance
        FROM sources AS s
        GLOBAL INNER JOIN (
            SELECT day_start_date, validator_index, ifNull(effective_balance, 0) AS effective_balance
            FROM {{ index .dep "{{transformation}}" "fct_validator_balance_daily" "helpers" "from" }} FINAL
            WHERE day_start_date >= toDate(fromUnixTimestamp({{ .bounds.start }}))
              AND day_start_date <= toDate(fromUnixTimestamp({{ .bounds.end }})) + 28
              AND validator_index GLOBAL IN (SELECT validator_index FROM sources)
              AND (validator_index, day_start_date) GLOBAL IN (SELECT validator_index, source_day FROM sources)
        ) AS b ON b.validator_index = s.validator_index AND b.day_start_date = s.source_day
        GLOBAL LEFT JOIN attribution AS a ON a.validator_index = s.validator_index
        WHERE b.effective_balance < 64000000000
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    day_start_date,
    organisation,
    operator_organisation,
    toUInt64(sum(consolidatable)) AS consolidatable_effective_balance,
    toUInt64(sum(queued)) AS queued_effective_balance,
    toUInt64(sum(requested)) AS requested_effective_balance_next_28d
FROM (
    SELECT
        day_start_date, organisation, operator_organisation,
        if(validators >= 2 AND small_effective_balance < small_validators * 64000000000, small_effective_balance, 0) AS consolidatable,
        queued_effective_balance AS queued,
        0 AS requested
    FROM groups

    UNION ALL

    SELECT d.day_start_date AS day_start_date, r.organisation AS organisation, r.operator_organisation AS operator_organisation, 0 AS consolidatable, 0 AS queued, r.effective_balance AS requested
    FROM requests AS r
    CROSS JOIN days AS d
    WHERE r.source_slot > d.snapshot_epoch * 32
      AND r.source_slot <= (d.snapshot_epoch + 6300) * 32

    UNION ALL

    SELECT day_start_date, organisation, operator_organisation, 0 AS consolidatable, 0 AS queued, 0 AS requested
    FROM `{{ .self.database }}`.`{{ .self.table }}` FINAL
    WHERE day_start_date BETWEEN toDate(fromUnixTimestamp({{ .bounds.start }})) AND toDate(fromUnixTimestamp({{ .bounds.end }}))
)
GROUP BY day_start_date, organisation, operator_organisation
SETTINGS join_use_nulls = 1, parallel_distributed_insert_select = 0
