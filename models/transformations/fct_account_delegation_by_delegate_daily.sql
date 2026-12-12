---
table: fct_account_delegation_by_delegate_daily
type: incremental
interval:
  type: block
  max: 100000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1h"
  backfill: "@every 5m"
tags:
  - daily
  - execution
  - eip7702
dependencies:
  - "{{transformation}}.int_transaction_authorization"
  - "{{transformation}}.int_account_delegation"
  - "{{transformation}}.int_execution_block_by_date"
---
-- Daily EIP-7702 delegations per delegate contract: the authorisations signed for it (intent) against the
-- accounts that started or stopped delegating to it (effect).
--
-- The zero address is the delegate of a clear: its authorisation_count counts clears signed, and
-- delegations_cleared on other delegates counts the accounts that cleared away from them.
-- delegations_added counts accounts that now delegate to the contract, by a set or by a replace from another
-- delegate, and delegations_removed counts accounts that moved away from it. authority_count leaves out an
-- authorisation whose signature did not recover, which xatu stores with an empty authority.
--
-- The block range is widened to the whole days it touches, so the day at the head is rewritten with its later
-- blocks and the ReplacingMergeTree keeps the latest row.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    day_bounds AS (
        SELECT
            toDate(min(block_date_time)) AS min_day,
            toDate(max(block_date_time)) AS max_day
        FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND block_number > 0
    ),
    days AS (
        SELECT
            block_number,
            toDate(block_date_time) AS day_start_date
        FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
        WHERE block_date_time >= (SELECT min_day FROM day_bounds)
            AND block_date_time < (SELECT max_day FROM day_bounds) + INTERVAL 1 DAY
    ),
    intents AS (
        SELECT
            d.day_start_date AS day_start_date,
            a.delegate AS delegate,
            toUInt32(count()) AS authorization_count,
            toUInt32(uniqExactIf(a.authority, a.authority != '')) AS authority_count,
            toUInt32(uniqExact(a.transaction_hash)) AS transaction_count
        FROM {{ index .dep "{{transformation}}" "int_transaction_authorization" "helpers" "from" }} AS a FINAL
        GLOBAL INNER JOIN days AS d ON d.block_number = a.block_number
        WHERE a.block_number BETWEEN (SELECT min(block_number) FROM days) AND (SELECT max(block_number) FROM days)
        GROUP BY day_start_date, delegate
    ),
    effects AS (
        SELECT
            d.day_start_date AS day_start_date,
            e.delegate AS delegate,
            e.added AS added,
            e.removed AS removed,
            e.cleared AS cleared
        FROM (
            SELECT block_number, assumeNotNull(delegate) AS delegate, 1 AS added, 0 AS removed, 0 AS cleared
            FROM {{ index .dep "{{transformation}}" "int_account_delegation" "helpers" "from" }} FINAL
            WHERE block_number BETWEEN (SELECT min(block_number) FROM days) AND (SELECT max(block_number) FROM days)
                AND delegate IS NOT NULL
            UNION ALL
            SELECT block_number, assumeNotNull(previous_delegate) AS delegate, 0 AS added, 1 AS removed, toUInt8(change = 'clear') AS cleared
            FROM {{ index .dep "{{transformation}}" "int_account_delegation" "helpers" "from" }} FINAL
            WHERE block_number BETWEEN (SELECT min(block_number) FROM days) AND (SELECT max(block_number) FROM days)
                AND previous_delegate IS NOT NULL
        ) AS e
        GLOBAL INNER JOIN days AS d ON d.block_number = e.block_number
    ),
    effect_counts AS (
        SELECT
            day_start_date,
            delegate,
            toUInt32(sum(added)) AS delegations_added,
            toUInt32(sum(removed)) AS delegations_removed,
            toUInt32(sum(cleared)) AS delegations_cleared
        FROM effects
        GROUP BY day_start_date, delegate
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    if(i.day_start_date = toDate(0), e.day_start_date, i.day_start_date) AS day_start_date,
    if(i.delegate = '', e.delegate, i.delegate) AS delegate,
    i.authorization_count AS authorization_count,
    i.authority_count AS authority_count,
    i.transaction_count AS transaction_count,
    e.delegations_added AS delegations_added,
    e.delegations_removed AS delegations_removed,
    e.delegations_cleared AS delegations_cleared
FROM intents AS i
FULL OUTER JOIN effect_counts AS e ON e.day_start_date = i.day_start_date AND e.delegate = i.delegate
SETTINGS parallel_distributed_insert_select = 0
