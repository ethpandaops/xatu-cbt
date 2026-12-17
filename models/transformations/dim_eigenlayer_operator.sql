---
table: dim_eigenlayer_operator
type: scheduled
schedule: "@every 1h"
tags:
  - execution
  - eigenlayer
dependencies:
  - "{{transformation}}.int_eigenlayer_operator_event"
  - "{{transformation}}.int_eigenlayer_staker_event"
  - "{{transformation}}.int_eigenlayer_slashing_event"
  - "{{transformation}}.fct_eigenlayer_validator"
---
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
operator_events AS (
    SELECT *
    FROM {{ index .dep "{{transformation}}" "int_eigenlayer_operator_event" "helpers" "from" }} FINAL
    WHERE operator != ''
),
operators AS (
    SELECT
        operator,
        minIf(event_block_number, event_name = 'operator_registered') AS registered_block_number,
        minIf(event_date_time, event_name = 'operator_registered') AS registered_date_time,
        argMaxIf(delegation_approver, (event_block_number, log_index), event_name IN ('operator_registered', 'operator_details_modified', 'delegation_approver_updated')) AS delegation_approver,
        argMaxIf(metadata_uri, (event_block_number, log_index), event_name = 'operator_metadata_uri_updated') AS metadata_uri
    FROM operator_events
    GROUP BY operator
    HAVING countIf(event_name = 'operator_registered') > 0
),
avs_registrations AS (
    SELECT operator, countIf(registered) AS avs_count
    FROM (
        SELECT
            operator,
            avs,
            argMax(event_name = 'operator_avs_registered', (event_block_number, log_index)) AS registered
        FROM operator_events
        WHERE event_name IN ('operator_avs_registered', 'operator_avs_deregistered')
        GROUP BY operator, avs
    )
    GROUP BY operator
),
operator_sets AS (
    SELECT operator, countIf(member) AS operator_set_count
    FROM (
        SELECT
            operator,
            avs,
            operator_set_id,
            argMax(event_name = 'operator_added_to_operator_set', (event_block_number, log_index)) AS member
        FROM operator_events
        WHERE event_name IN ('operator_added_to_operator_set', 'operator_removed_from_operator_set')
        GROUP BY operator, avs, operator_set_id
    )
    GROUP BY operator
),
stakers AS (
    SELECT operator, count() AS delegated_staker_count
    FROM (
        SELECT
            staker,
            argMax(if(event_name = 'staker_delegated', operator, ''), (event_block_number, log_index)) AS operator
        FROM {{ index .dep "{{transformation}}" "int_eigenlayer_staker_event" "helpers" "from" }} FINAL
        WHERE event_name IN ('staker_delegated', 'staker_undelegated', 'staker_force_undelegated')
        GROUP BY staker
    )
    -- Registering as an operator delegates the operator to itself.
    WHERE operator != '' AND staker != operator
    GROUP BY operator
),
validators AS (
    SELECT operator, countIf(is_restaked) AS restaked_validator_count
    FROM {{ index .dep "{{transformation}}" "fct_eigenlayer_validator" "helpers" "from" }} FINAL
    WHERE operator != ''
    GROUP BY operator
),
slashings AS (
    SELECT
        operator,
        uniqExact(transaction_hash, log_index) AS slashing_count,
        max(event_date_time) AS last_slashed_date_time
    FROM {{ index .dep "{{transformation}}" "int_eigenlayer_slashing_event" "helpers" "from" }} FINAL
    WHERE event_name = 'operator_slashed'
    GROUP BY operator
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    o.operator,
    o.registered_block_number,
    o.registered_date_time,
    o.delegation_approver,
    o.metadata_uri,
    toUInt32(a.avs_count) AS avs_count,
    toUInt32(s.operator_set_count) AS operator_set_count,
    toUInt32(st.delegated_staker_count) AS delegated_staker_count,
    toUInt32(v.restaked_validator_count) AS restaked_validator_count,
    toUInt32(sl.slashing_count) AS slashing_count,
    if(sl.slashing_count > 0, sl.last_slashed_date_time, NULL) AS last_slashed_date_time
FROM operators AS o
GLOBAL LEFT JOIN avs_registrations AS a ON o.operator = a.operator
GLOBAL LEFT JOIN operator_sets AS s ON o.operator = s.operator
GLOBAL LEFT JOIN stakers AS st ON o.operator = st.operator
GLOBAL LEFT JOIN validators AS v ON o.operator = v.operator
GLOBAL LEFT JOIN slashings AS sl ON o.operator = sl.operator;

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
