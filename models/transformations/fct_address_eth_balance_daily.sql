---
table: fct_address_eth_balance_daily
type: incremental
interval:
  type: slot
  min: 86400
  max: 86400
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 30s"
tags:
  - daily
  - execution
  - balance
dependencies:
  - "{{transformation}}.int_address_eth_withdrawal_by_slot"
---
-- The block-interval tables this slot-interval model reads can't be its declared dependencies, so it reads them
-- directly. int_address_eth_balance_daily depends on the others and also writes the day in progress, so this first
-- statement fails the task, and CBT retries it, until the next day is there and the irregular balances are loaded.
SELECT throwIf(
    (
        SELECT count()
        FROM (
            SELECT 1
            FROM `{{ .self.database }}`.`int_address_eth_balance_daily`
            WHERE day_start_date = toDate(fromUnixTimestamp({{ .bounds.end }}))
            LIMIT 1
        )
    ) = 0
    OR (
        '{{ default "" .env.GENESIS_ALLOC_URL }}{{ default "" .env.DAO_DRAIN_LIST_URL }}' != ''
        AND (SELECT count() FROM (SELECT 1 FROM `{{ .self.database }}`.`dim_address_irregular_balance` LIMIT 1)) = 0
    ),
    'int_address_eth_balance_daily has not reached the next day or dim_address_irregular_balance is not loaded yet'
);

INSERT INTO `{{ .self.database }}`.`int_address_eth_balance_seed`
WITH
    toDate(fromUnixTimestamp({{ .bounds.end }})) - 1 AS d,
    toDateTime(d + 1) AS day_end,
    toUInt256('10000000000000000000') AS floor_wei,
    (
        SELECT min(block_number)
        FROM `{{ .self.database }}`.`int_execution_block_by_date`
        WHERE toDate(block_date_time) = (SELECT min(day_start_date) FROM `{{ .self.database }}`.`int_address_eth_balance_daily`)
    ) AS daily_first_block,
    (
        SELECT count() > 0
        FROM (
            SELECT 1
            FROM `{{ .self.database }}`.`{{ .self.table }}`
            WHERE day_start_date = d - 1
            LIMIT 1
        )
    ) AS has_prev
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    d AS day_start_date,
    address,
    max(is_withdrawal) AS withdrawal_address
FROM (
    SELECT DISTINCT address, true AS is_withdrawal
    FROM {{ index .dep "{{transformation}}" "int_address_eth_withdrawal_by_slot" "helpers" "from" }}
    WHERE slot_start_date_time < day_end AND NOT has_prev
    UNION ALL
    SELECT DISTINCT address, false
    FROM `{{ .self.database }}`.`int_address_eth_reward_by_block`
    WHERE NOT has_prev
    UNION ALL
    SELECT DISTINCT address, false
    FROM `{{ .self.database }}`.`dim_address_irregular_balance`
    WHERE NOT has_prev
    UNION ALL
    SELECT address, false
    FROM `{{ .self.database }}`.`int_address_eth_balance_last_diff`
    WHERE block_number < daily_first_block AND balance >= floor_wei AND NOT has_prev
    UNION ALL
    SELECT DISTINCT address, false
    FROM `{{ .self.database }}`.`int_address_eth_balance_daily`
    WHERE day_start_date != d AND (balance_before >= floor_wei OR balance_after >= floor_wei) AND NOT has_prev
)
GROUP BY address;

INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    toDate(fromUnixTimestamp({{ .bounds.end }})) - 1 AS d,
    toDateTime(d) AS day_start,
    toDateTime(d + 1) AS day_end,
    toUInt256('10000000000000000000') AS floor_wei,
    (
        SELECT (min(block_number), max(block_number))
        FROM `{{ .self.database }}`.`int_execution_block_by_date`
        WHERE toDate(block_date_time) = d
    ) AS day_blocks,
    toUInt32(day_blocks.1) AS d_first,
    toUInt32(day_blocks.2) AS d_last,
    (
        SELECT min(block_number)
        FROM `{{ .self.database }}`.`int_execution_block_by_date`
        WHERE toDate(block_date_time) = (SELECT min(day_start_date) FROM `{{ .self.database }}`.`int_address_eth_balance_daily`)
    ) AS daily_first_block,
    (
        SELECT count() > 0
        FROM (
            SELECT 1
            FROM `{{ .self.database }}`.`{{ .self.table }}`
            WHERE day_start_date = d - 1
            LIMIT 1
        )
    ) AS has_prev,
    prev AS (
        SELECT address, balance, signed_block_number, created_block_number, withdrawal_address
        FROM `{{ .self.database }}`.`{{ .self.table }}` FINAL
        WHERE day_start_date = d - 1
    ),
    diffed AS (
        SELECT address, last_block_date_time, balance_after
        FROM `{{ .self.database }}`.`int_address_eth_balance_daily` FINAL
        WHERE day_start_date = d
    ),
    credited AS (
        SELECT
            c.address AS address,
            sum(c.amount) AS amount,
            sumIf(c.amount, c.credit_time >= e.last_block_date_time) AS amount_after_last_diff,
            max(c.is_withdrawal) AS is_withdrawal
        FROM (
            SELECT address, slot_start_date_time AS credit_time, amount, true AS is_withdrawal
            FROM {{ index .dep "{{transformation}}" "int_address_eth_withdrawal_by_slot" "helpers" "from" }} FINAL
            WHERE slot_start_date_time >= day_start AND slot_start_date_time < day_end
            UNION ALL
            SELECT address, block_date_time, amount, false
            FROM `{{ .self.database }}`.`int_address_eth_reward_by_block` FINAL
            WHERE block_number BETWEEN d_first AND d_last
        ) AS c
        LEFT JOIN diffed AS e ON e.address = c.address
        GROUP BY c.address
    ),
    seed AS (
        SELECT address, withdrawal_address
        FROM `{{ .self.database }}`.`int_address_eth_balance_seed` FINAL
        WHERE day_start_date = d AND NOT has_prev
    ),
    lookup AS (
        SELECT DISTINCT address
        FROM (
            SELECT address FROM credited
            UNION ALL
            SELECT address FROM seed
        )
        WHERE address NOT IN (SELECT address FROM diffed)
            AND address NOT IN (SELECT address FROM prev)
    ),
    anchor AS (
        SELECT
            address,
            has_before,
            before_time,
            before_balance,
            has_after,
            after_time,
            after_balance,
            has_last_diff,
            last_diff_block,
            multiIf(
                has_irregular AND (NOT has_last_diff OR irregular_block > last_diff_block), (irregular_time, irregular_balance),
                has_last_diff, (last_diff_time, last_diff_balance),
                (toDateTime(0), toUInt256(0))
            ) AS base
        FROM (
            SELECT
                l.address AS address,
                b.address != '' AS has_before,
                b.closing.1 AS before_time,
                b.closing.2 AS before_balance,
                f.address != '' AS has_after,
                f.opening.1 AS after_time,
                f.opening.2 AS after_balance,
                ld.address != '' AS has_last_diff,
                ld.block_number AS last_diff_block,
                ld.block_date_time AS last_diff_time,
                ld.balance AS last_diff_balance,
                ir.address != '' AS has_irregular,
                ir.latest.1 AS irregular_block,
                ir.latest.2 AS irregular_time,
                ir.latest.3 AS irregular_balance
            FROM lookup AS l
            LEFT JOIN (
                SELECT address, argMax((last_block_date_time, balance_after), day_start_date) AS closing
                FROM `{{ .self.database }}`.`int_address_eth_balance_daily`
                WHERE address GLOBAL IN (SELECT address FROM lookup) AND day_start_date < d
                GROUP BY address
            ) AS b ON b.address = l.address
            LEFT JOIN (
                SELECT address, argMin((first_block_date_time, balance_before), day_start_date) AS opening
                FROM `{{ .self.database }}`.`int_address_eth_balance_daily`
                WHERE address GLOBAL IN (SELECT address FROM lookup) AND day_start_date > d
                GROUP BY address
            ) AS f ON f.address = l.address
            LEFT JOIN (
                SELECT address, block_number, block_date_time, balance
                FROM `{{ .self.database }}`.`int_address_eth_balance_last_diff` FINAL
                WHERE address GLOBAL IN (SELECT address FROM lookup)
            ) AS ld ON ld.address = l.address
            LEFT JOIN (
                SELECT i.address AS address, argMax((i.block_number, toDateTime(t.block_date_time), i.balance), i.block_number) AS latest
                FROM (
                    SELECT address, block_number, balance
                    FROM `{{ .self.database }}`.`dim_address_irregular_balance` FINAL
                    WHERE address GLOBAL IN (SELECT address FROM lookup) AND block_number <= d_last
                ) AS i
                LEFT JOIN (
                    SELECT block_number, block_date_time
                    FROM `{{ .self.database }}`.`int_execution_block_by_date`
                    WHERE block_number GLOBAL IN (SELECT DISTINCT block_number FROM `{{ .self.database }}`.`dim_address_irregular_balance`)
                    LIMIT 1 BY block_number
                ) AS t ON t.block_number = i.block_number
                GROUP BY i.address
            ) AS ir ON ir.address = l.address
        )
    ),
    anchor_credited AS (
        SELECT
            c.address AS address,
            sumIf(c.amount, c.credit_time >= a.before_time AND c.credit_time < day_end) AS since_before,
            sumIf(c.amount, c.credit_time >= day_end AND c.credit_time < a.after_time) AS until_after,
            sumIf(c.amount, c.credit_time >= a.base.1 AND c.credit_time < day_end) AS since_base,
            countIf(c.is_withdrawal AND c.credit_time < day_end) > 0 AS withdrawn_through_day
        FROM (
            SELECT address, slot_start_date_time AS credit_time, amount, true AS is_withdrawal
            FROM {{ index .dep "{{transformation}}" "int_address_eth_withdrawal_by_slot" "helpers" "from" }} FINAL
            WHERE address GLOBAL IN (SELECT address FROM lookup)
            UNION ALL
            SELECT address, block_date_time, amount, false
            FROM `{{ .self.database }}`.`int_address_eth_reward_by_block` FINAL
            WHERE address GLOBAL IN (SELECT address FROM lookup)
        ) AS c
        INNER JOIN anchor AS a ON a.address = c.address
        GROUP BY c.address
    ),
    based AS (
        SELECT
            a.address AS address,
            multiIf(
                a.has_before, a.before_balance + aw.since_before,
                a.has_after, toUInt256(a.after_balance - aw.until_after),
                a.base.2 + aw.since_base
            ) AS balance,
            aw.withdrawn_through_day AS withdrawn_through_day
        FROM anchor AS a
        LEFT JOIN anchor_credited AS aw ON aw.address = a.address
        WHERE throwIf(
                NOT a.has_before AND NOT a.has_after AND a.has_last_diff AND a.last_diff_block >= daily_first_block,
                'an address has a balance diff after int_address_eth_balance_daily begins but no row in it yet'
            ) = 0
            AND throwIf(
                NOT a.has_before AND a.has_after AND aw.until_after > a.after_balance,
                'credits before an address''s next balance diff exceed its balance then'
            ) = 0
    ),
    balances AS (
        SELECT
            address,
            multiIf(
                max(src_diffed) = 1, max(src_diffed_balance) + max(src_credited_after_last_diff),
                max(src_prev) = 1, max(src_prev_balance) + max(src_credited),
                max(src_based_balance)
            ) AS balance,
            max(src_prev) AS is_prev,
            max(src_prev_signed) AS prev_signed,
            max(src_prev_created) AS prev_created,
            max(src_withdrawal_address) AS is_withdrawal_address
        FROM (
            SELECT
                address,
                toUInt8(1) AS src_prev,
                toUInt8(0) AS src_diffed,
                balance AS src_prev_balance,
                toUInt256(0) AS src_diffed_balance,
                toUInt256(0) AS src_based_balance,
                toUInt256(0) AS src_credited,
                toUInt256(0) AS src_credited_after_last_diff,
                ifNull(signed_block_number, toUInt32(0)) AS src_prev_signed,
                ifNull(created_block_number, toUInt32(0)) AS src_prev_created,
                toUInt8(withdrawal_address) AS src_withdrawal_address
            FROM prev
            UNION ALL
            SELECT address, toUInt8(0), toUInt8(1), toUInt256(0), balance_after, toUInt256(0), toUInt256(0), toUInt256(0), toUInt32(0), toUInt32(0), toUInt8(0)
            FROM diffed
            UNION ALL
            SELECT address, toUInt8(0), toUInt8(0), toUInt256(0), toUInt256(0), toUInt256(0), amount, amount_after_last_diff, toUInt32(0), toUInt32(0), toUInt8(is_withdrawal)
            FROM credited
            UNION ALL
            SELECT address, toUInt8(0), toUInt8(0), toUInt256(0), toUInt256(0), balance, toUInt256(0), toUInt256(0), toUInt32(0), toUInt32(0), toUInt8(withdrawn_through_day)
            FROM based
            UNION ALL
            SELECT address, toUInt8(0), toUInt8(0), toUInt256(0), toUInt256(0), toUInt256(0), toUInt256(0), toUInt256(0), toUInt32(0), toUInt32(0), toUInt8(1)
            FROM seed
            WHERE withdrawal_address
        )
        GROUP BY address
        HAVING balance >= floor_wei OR is_withdrawal_address = 1
    ),
    day_event AS (
        SELECT address, min(signed) AS signed, min(created) AS created
        FROM (
            SELECT address, block_number AS signed, toUInt32(4294967295) AS created
            FROM `{{ .self.database }}`.`int_address_first_signed`
            WHERE block_number BETWEEN d_first AND d_last
            UNION ALL
            SELECT contract_address, toUInt32(4294967295), block_number
            FROM `{{ .self.database }}`.`int_contract_creation`
            WHERE block_number BETWEEN d_first AND d_last
        )
        GROUP BY address
    ),
    entrant AS (
        SELECT address FROM diffed WHERE balance_after >= floor_wei
        UNION ALL
        SELECT address FROM credited
        UNION ALL
        SELECT address FROM lookup
        UNION ALL
        SELECT address FROM seed WHERE withdrawal_address
    ),
    entrant_event AS (
        SELECT address, min(signed) AS signed, min(created) AS created
        FROM (
            SELECT address, block_number AS signed, toUInt32(4294967295) AS created
            FROM `{{ .self.database }}`.`int_address_first_signed`
            WHERE address GLOBAL IN (SELECT address FROM entrant)
                AND address GLOBAL NOT IN (SELECT address FROM prev)
                AND block_number <= d_last
            UNION ALL
            SELECT contract_address, toUInt32(4294967295), block_number
            FROM `{{ .self.database }}`.`int_contract_creation`
            WHERE contract_address GLOBAL IN (SELECT address FROM entrant)
                AND contract_address GLOBAL NOT IN (SELECT address FROM prev)
                AND block_number <= d_last
        )
        GROUP BY address
    ),
    classified AS (
        SELECT
            address,
            balance,
            if(signed_any = 4294967295, 0, signed_any) AS signed,
            if(created_any = 4294967295, 0, created_any) AS created,
            is_withdrawal_address
        FROM (
            SELECT
                b.address AS address,
                b.balance AS balance,
                if(b.is_prev = 1, if(b.prev_signed > 0, b.prev_signed, de.signed), ee.signed) AS signed_any,
                if(b.is_prev = 1, if(b.prev_created > 0, b.prev_created, de.created), ee.created) AS created_any,
                b.is_withdrawal_address = 1 AS is_withdrawal_address
            FROM balances AS b
            LEFT JOIN day_event AS de ON de.address = b.address
            LEFT JOIN entrant_event AS ee ON ee.address = b.address
        )
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    d AS day_start_date,
    address,
    balance,
    multiIf(created > 0, 'contract', signed > 0, 'signed', 'never_signed') AS key_exposure,
    nullIf(signed, 0) AS signed_block_number,
    nullIf(created, 0) AS created_block_number,
    is_withdrawal_address AS withdrawal_address
FROM classified
WHERE address NOT IN splitByChar(',', '{{ default "" .env.KEY_EXPOSURE_EXCLUDED_ADDRESSES }}')
SETTINGS
    join_algorithm = 'hash'
