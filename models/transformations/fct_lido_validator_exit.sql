---
table: fct_lido_validator_exit
type: scheduled
schedule: "@every 1h"
tags:
  - validator
  - lido
dependencies:
  - "{{transformation}}.dim_validator"
  - "{{transformation}}.int_lido_exit_request"
  - "{{transformation}}.fct_validator_event"
---
-- Lido validators are those whose withdrawal credentials point at the Lido withdrawal vault, which
-- differs per network. A consolidation into another Lido validator keeps the stake in Lido. The
-- module and node operator come from Lido's first exit request, so they are NULL without one.
-- fct_validator_event is read without FINAL because a replaced row keeps its slot and type, so
-- min and argMin give the same result.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
lido AS (
    SELECT validator_index, pubkey
    FROM {{ index .dep "{{transformation}}" "dim_validator" "helpers" "from" }} FINAL
    WHERE withdrawal_address = {{ if eq .env.NETWORK "mainnet" }}'0xb9d7934878b5fb9610b3fe8a5e441e8fad7e293f'{{ else if eq .env.NETWORK "hoodi" }}'0x4473dcddbf77679a643bdb654dbd86d67f8d32f2'{{ else }}''{{ end }}
),
requests AS (
    SELECT
        validator_index,
        toUInt32(count()) AS request_count,
        argMin(pubkey, event_block_number * 100000 + log_index) AS pubkey,
        argMin(staking_module_id, event_block_number * 100000 + log_index) AS staking_module_id,
        argMin(node_operator_id, event_block_number * 100000 + log_index) AS node_operator_id,
        argMin(event_date_time, event_block_number * 100000 + log_index) AS first_request_date_time,
        min(event_block_number) AS first_request_block_number,
        argMin(transaction_hash, event_block_number * 100000 + log_index) AS first_request_transaction_hash
    FROM {{ index .dep "{{transformation}}" "int_lido_exit_request" "helpers" "from" }} FINAL
    GROUP BY validator_index
),
exits AS (
    SELECT
        validator_index,
        argMin(event_type, (slot, event_type)) AS exit_type,
        argMin(counterparty_validator_index, (slot, event_type)) AS counterparty_validator_index,
        min(slot) AS exit_slot,
        min(slot_start_date_time) AS exit_slot_start_date_time
    FROM {{ index .dep "{{transformation}}" "fct_validator_event" "helpers" "from" }}
    WHERE event_type IN ('voluntary_exit', 'exit_request', 'consolidation_source', 'slashed')
        AND validator_index GLOBAL IN (SELECT validator_index FROM lido)
    GROUP BY validator_index
),
indexes AS (
    SELECT validator_index FROM requests
    UNION DISTINCT
    SELECT validator_index FROM exits
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    i.validator_index AS validator_index,
    coalesce(r.pubkey, l.pubkey, '') AS pubkey,
    r.staking_module_id AS staking_module_id,
    r.node_operator_id AS node_operator_id,
    multiIf(
        e.exit_slot IS NULL, 'requested_not_exited',
        e.exit_type = 'consolidation_source'
            AND e.counterparty_validator_index GLOBAL IN (SELECT validator_index FROM lido), 'consolidated_within_lido',
        r.request_count IS NULL AND e.exit_type = 'exit_request', 'triggered_by_module',
        r.request_count IS NULL, 'exited_without_request',
        e.exit_slot_start_date_time >= r.first_request_date_time, 'exited_after_request',
        'exited_before_request'
    ) AS status,
    ifNull(r.request_count, 0) AS request_count,
    r.first_request_date_time AS first_request_date_time,
    r.first_request_block_number AS first_request_block_number,
    r.first_request_transaction_hash AS first_request_transaction_hash,
    e.exit_type AS exit_type,
    e.exit_slot AS exit_slot,
    e.exit_slot_start_date_time AS exit_slot_start_date_time,
    if(
        status = 'exited_after_request',
        toInt64(e.exit_slot_start_date_time) - toInt64(r.first_request_date_time),
        NULL
    ) AS request_to_exit_seconds
FROM indexes AS i
GLOBAL LEFT JOIN requests AS r ON i.validator_index = r.validator_index
GLOBAL LEFT JOIN exits AS e ON i.validator_index = e.validator_index
GLOBAL LEFT JOIN lido AS l ON i.validator_index = l.validator_index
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
