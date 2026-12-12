---
table: int_address_eth_reward_by_block
type: incremental
interval:
  type: block
  max: 50000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 10s"
tags:
  - execution
  - balance
  - reward
dependencies:
  - "{{external}}.canonical_execution_traces"
  - "{{transformation}}.int_execution_block_by_date"
---
INSERT INTO
  `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    r.block AS block_number,
    b.block_time AS block_date_time,
    r.address AS address,
    r.reward_count AS reward_count,
    r.amount AS amount
FROM (
    SELECT
        toUInt32(block_number) AS block,
        action_from AS address,
        toUInt32(count()) AS reward_count,
        sum(action_value) AS amount
    FROM (
        SELECT block_number, internal_index, action_from, action_value
        FROM {{ index .dep "{{external}}" "canonical_execution_traces" "helpers" "from" }}
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND action_type = 'reward'
        LIMIT 1 BY block_number, internal_index
    )
    GROUP BY block, address
) AS r
GLOBAL INNER JOIN (
    SELECT toUInt32(block_number) AS block, toDateTime(block_date_time) AS block_time
    FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
) AS b ON b.block = r.block
