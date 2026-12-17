---
table: fct_eigenlayer_withdrawal
type: scheduled
schedule: "@every 1h"
tags:
  - execution
  - eigenlayer
dependencies:
  - "{{transformation}}.int_eigenlayer_withdrawal"
---
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
events AS (
    SELECT *
    FROM {{ index .dep "{{transformation}}" "int_eigenlayer_withdrawal" "helpers" "from" }} FINAL
),
completed AS (
    SELECT
        withdrawal_root,
        argMin(event_block_number, (event_block_number, log_index)) AS completed_block_number,
        argMin(event_date_time, (event_block_number, log_index)) AS completed_date_time,
        argMin(transaction_hash, (event_block_number, log_index)) AS completed_transaction_hash
    FROM events
    WHERE event_name IN ('withdrawal_completed', 'slashing_withdrawal_completed')
    GROUP BY withdrawal_root
),
migrated AS (
    SELECT
        old_withdrawal_root AS withdrawal_root,
        any(withdrawal_root) AS migrated_to_withdrawal_root
    FROM events
    WHERE event_name = 'withdrawal_migrated'
    GROUP BY old_withdrawal_root
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    q.withdrawal_root,
    q.contract_name,
    q.staker,
    q.delegated_to,
    q.withdrawer,
    q.nonce,
    q.start_block,
    q.strategies,
    q.shares,
    q.shares_to_withdraw,
    q.event_block_number AS queued_block_number,
    q.event_date_time AS queued_date_time,
    q.transaction_hash AS queued_transaction_hash,
    multiIf(
        c.withdrawal_root != '', 'completed',
        m.withdrawal_root != '', 'migrated',
        'queued'
    ) AS status,
    if(c.withdrawal_root != '', c.completed_block_number, NULL) AS completed_block_number,
    if(c.withdrawal_root != '', c.completed_date_time, NULL) AS completed_date_time,
    if(c.withdrawal_root != '', c.completed_transaction_hash, NULL) AS completed_transaction_hash,
    m.migrated_to_withdrawal_root
FROM events AS q
GLOBAL LEFT JOIN completed AS c ON q.withdrawal_root = c.withdrawal_root
GLOBAL LEFT JOIN migrated AS m ON q.withdrawal_root = m.withdrawal_root
WHERE q.event_name IN ('withdrawal_queued', 'slashing_withdrawal_queued');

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
