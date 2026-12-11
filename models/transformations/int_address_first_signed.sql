---
table: int_address_first_signed
type: incremental
interval:
  type: block
  max: 50000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 10s"
  backfill: "@every 5m"
tags:
  - execution
  - address
dependencies:
  - "{{external}}.canonical_execution_nonce_diffs"
  - "{{external}}.canonical_execution_contracts"
---
INSERT INTO
  `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    address,
    first_block AS block_number
FROM (
    SELECT address, min(toUInt32(block_number)) AS first_block
    FROM {{ index .dep "{{external}}" "canonical_execution_nonce_diffs" "helpers" "from" }}
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND from_value = 0
        AND to_value > 0
        AND (address, toUInt32(block_number)) GLOBAL NOT IN (
            SELECT contract_address, toUInt32(block_number)
            FROM {{ index .dep "{{external}}" "canonical_execution_contracts" "helpers" "from" }}
            WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
                AND meta_network_name = '{{ .env.NETWORK }}'
        )
    GROUP BY address
)
