---
table: fct_bridge_escrow_balance_daily
type: incremental
interval:
  type: block
  max: 50000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 5m"
tags:
  - daily
  - execution
  - bridge
dependencies:
  - "{{external}}.canonical_execution_balance_diffs"
  - "{{external}}.canonical_execution_erc20_transfers"
  - "{{transformation}}.int_execution_block_by_date"
  - "{{transformation}}.dim_bridge_contract"
---
-- dim_bridge_contract is a scheduled model, so CBT does not wait for it. A range processed before it has run would
-- miss every contract for good, so this first statement fails the task, and CBT retries it, until it has. The registry
-- lists mainnet contracts only, so other networks run with no rows.
SELECT throwIf(
    (
        SELECT count()
        FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
        WHERE holds_eth OR holds_tokens
    ) = 0
        AND '{{ .env.NETWORK }}' = 'mainnet',
    'dim_bridge_contract has no contracts holding bridged funds yet, waiting for it to run'
);

-- Each run carries balances forward from the day before its first day. Some bridge contract has held funds every
-- day since the first one, so once this table has rows, that day must have rows too. Reading it short would
-- restart token balances from zero and drop unchanged ones for good, so this statement fails the task, and CBT
-- retries it, until the day is readable.
SELECT throwIf(
    (
        SELECT count() > 0
        FROM `{{ .self.database }}`.`{{ .self.table }}`
        WHERE day_start_date < (
            SELECT toDate(min(block_date_time))
            FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
            WHERE block_number BETWEEN greatest({{ .bounds.start }}, 2) - 1 AND {{ .bounds.end }}
        )
    )
    AND (
        SELECT count() = 0
        FROM `{{ .self.database }}`.`{{ .self.table }}` FINAL
        WHERE day_start_date = (
            SELECT toDate(min(block_date_time)) - 1
            FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
            WHERE block_number BETWEEN greatest({{ .bounds.start }}, 2) - 1 AND {{ .bounds.end }}
        )
    ),
    'fct_bridge_escrow_balance_daily has no rows for the day before this range, waiting for them to be readable'
);

INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    registry AS (
        SELECT
            address,
            role,
            chain,
            shared_with,
            start_block,
            ifNull(end_block, toUInt32(4294967295)) AS end_block,
            holds_eth,
            holds_tokens
        FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
        WHERE holds_eth OR holds_tokens
    ),
    contracts AS (
        SELECT
            address,
            argMax(chain, start_block) AS chain,
            argMax(role, start_block) AS role,
            argMax(shared_with, start_block) AS shared_with,
            max(holds_eth) AS tracks_eth,
            max(holds_tokens) AS tracks_tokens
        FROM registry
        GROUP BY address
    ),
    day_bounds AS (
        SELECT
            toDate(min(block_date_time)) AS min_day,
            toDate(max(block_date_time)) AS end_day
        FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN greatest({{ .bounds.start }}, 2) - 1 AND {{ .bounds.end }}
    ),
    day_blocks AS (
        SELECT block_number, toDate(block_date_time) AS day
        FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
        WHERE toDate(block_date_time) >= (SELECT min_day FROM day_bounds)
            AND toDate(block_date_time) <= (SELECT end_day FROM day_bounds)
            AND block_number BETWEEN 1 AND {{ .bounds.end }}
    ),
    days AS (
        SELECT day, toUInt32(max(block_number)) AS last_block
        FROM day_blocks
        GROUP BY day
    ),
    eth_changes AS (
        SELECT
            b.day AS day,
            d.address AS address,
            '' AS token_address,
            CAST(argMax(toInt256(d.after_value), (d.block_number, d.transaction_index, d.last_internal_index)) AS Nullable(Int256)) AS closing,
            toInt256(0) AS net,
            sum(if(d.after_value > d.before_value, toUInt256(d.after_value - d.before_value), toUInt256(0))) AS inflow,
            sum(if(d.before_value > d.after_value, toUInt256(d.before_value - d.after_value), toUInt256(0))) AS outflow,
            toUInt32(count()) AS change_count
        FROM (
            SELECT
                block_number,
                transaction_index,
                max(internal_index) AS last_internal_index,
                address,
                argMin(from_value, internal_index) AS before_value,
                argMax(to_value, internal_index) AS after_value
            FROM {{ index .dep "{{external}}" "canonical_execution_balance_diffs" "helpers" "from" }}
            WHERE block_number BETWEEN (SELECT min(block_number) FROM day_blocks) AND (SELECT max(block_number) FROM day_blocks)
                AND meta_network_name = '{{ .env.NETWORK }}'
                AND address GLOBAL IN (SELECT address FROM contracts WHERE tracks_eth)
            GROUP BY block_number, transaction_index, transaction_hash, address
        ) AS d
        GLOBAL INNER JOIN day_blocks AS b ON d.block_number = b.block_number
        GROUP BY day, address
    ),
    token_changes AS (
        SELECT
            b.day AS day,
            t.holder AS address,
            t.token AS token_address,
            CAST(NULL AS Nullable(Int256)) AS closing,
            toInt256(sum(t.amount_in)) - toInt256(sum(t.amount_out)) AS net,
            sum(t.amount_in) AS inflow,
            sum(t.amount_out) AS outflow,
            toUInt32(count()) AS change_count
        FROM (
            SELECT block_number, token, holder, amount_in, amount_out
            FROM (
                SELECT
                    block_number,
                    any(erc20) AS token,
                    any(from_address) AS sender,
                    any(to_address) AS recipient,
                    any(value) AS amount
                FROM {{ index .dep "{{external}}" "canonical_execution_erc20_transfers" "helpers" "from" }}
                WHERE block_number BETWEEN (SELECT min(block_number) FROM day_blocks) AND (SELECT max(block_number) FROM day_blocks)
                    AND meta_network_name = '{{ .env.NETWORK }}'
                    -- EIP-7708 ETH transfer logs come from the system address and share the ERC20 Transfer signature.
                    AND erc20 != '0xfffffffffffffffffffffffffffffffffffffffe'
                    AND (
                        to_address GLOBAL IN (SELECT address FROM contracts WHERE tracks_tokens)
                        OR from_address GLOBAL IN (SELECT address FROM contracts WHERE tracks_tokens)
                    )
                GROUP BY block_number, transaction_hash, log_index
            )
            ARRAY JOIN
                [recipient, sender] AS holder,
                [amount, toUInt256(0)] AS amount_in,
                [toUInt256(0), amount] AS amount_out
            WHERE holder GLOBAL IN (SELECT address FROM contracts WHERE tracks_tokens)
        ) AS t
        GLOBAL INNER JOIN day_blocks AS b ON t.block_number = b.block_number
        GROUP BY day, address, token_address
    ),
    changes AS (
        SELECT * FROM eth_changes
        UNION ALL
        SELECT * FROM token_changes
    ),
    previous AS (
        SELECT address, token_address, CAST(balance AS Nullable(Int256)) AS balance
        FROM `{{ .self.database }}`.`{{ .self.table }}` FINAL
        WHERE day_start_date = (SELECT min_day FROM day_bounds) - 1
            AND balance != 0
    ),
    holdings AS (
        SELECT address, token_address FROM previous
        UNION DISTINCT
        SELECT address, token_address FROM changes
    ),
    custody AS (
        SELECT
            d.day AS day,
            r.address AS address,
            max(r.holds_eth AND d.last_block BETWEEN r.start_block AND r.end_block) AS eth_custody,
            max(r.holds_tokens AND d.last_block BETWEEN r.start_block AND r.end_block) AS token_custody
        FROM days AS d
        CROSS JOIN registry AS r
        GROUP BY day, address
    ),
    running AS (
        SELECT
            h.address AS address,
            h.token_address AS token_address,
            d.day AS day,
            p.balance AS previous_balance,
            c.closing AS closing,
            c.net AS net,
            c.inflow AS inflow,
            c.outflow AS outflow,
            c.change_count AS change_count,
            if(
                h.token_address = '',
                ifNull(last_value(c.closing) OVER w, ifNull(p.balance, toInt256(0))),
                ifNull(p.balance, toInt256(0)) + sum(c.net) OVER w
            ) AS balance,
            sum(c.change_count) OVER w AS changes_so_far
        FROM holdings AS h
        CROSS JOIN days AS d
        LEFT JOIN changes AS c ON c.address = h.address AND c.token_address = h.token_address AND c.day = d.day
        LEFT JOIN previous AS p ON p.address = h.address AND p.token_address = h.token_address
        WINDOW w AS (PARTITION BY h.address, h.token_address ORDER BY d.day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    r.day AS day_start_date,
    k.chain AS chain,
    k.role AS role,
    r.address AS address,
    r.token_address AS token_address,
    toInt256(r.balance) AS balance,
    r.inflow AS inflow,
    r.outflow AS outflow,
    r.change_count AS transfer_count,
    if(r.token_address = '', u.eth_custody, u.token_custody) AS is_custody,
    k.shared_with AS shared_with
FROM running AS r
GLOBAL INNER JOIN contracts AS k ON k.address = r.address
GLOBAL INNER JOIN custody AS u ON u.address = r.address AND u.day = r.day
WHERE (r.previous_balance IS NOT NULL OR r.changes_so_far > 0)
    AND (r.balance != 0 OR r.change_count > 0)
SETTINGS join_use_nulls = 0
