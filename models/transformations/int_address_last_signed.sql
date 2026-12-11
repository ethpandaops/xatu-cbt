---
table: int_address_last_signed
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
  - address
dependencies:
  - "{{external}}.canonical_execution_nonce_diffs"
  - "{{external}}.canonical_execution_block"
  - "{{external}}.canonical_execution_contracts"
---
-- Each range looks up the block every address last signed in before it, from the ranges written before, so this
-- model only fills forward and int_address_signing_after_dormancy is right only when both tables were filled from the
-- first block in order. Resetting one means emptying both. A retried range ignores its own earlier writes.
INSERT INTO `{{ .self.database }}`.`int_address_signing_after_dormancy`
WITH
    signers AS (
        SELECT address, min(toUInt32(block_number)) AS first_block
        FROM {{ index .dep "{{external}}" "canonical_execution_nonce_diffs" "helpers" "from" }}
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND to_value > from_value
            AND (address, toUInt32(block_number)) GLOBAL NOT IN (
                SELECT contract_address, toUInt32(block_number)
                FROM {{ index .dep "{{external}}" "canonical_execution_contracts" "helpers" "from" }}
                WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
                    AND meta_network_name = '{{ .env.NETWORK }}'
            )
        GROUP BY address
    ),
    previous AS (
        SELECT address, argMax((block_number, block_date_time), block_number) AS last
        FROM `{{ .self.database }}`.`{{ .self.table }}`
        WHERE address GLOBAL IN (SELECT address FROM signers)
            AND block_number < {{ .bounds.start }}
        GROUP BY address
    ),
    blocks AS (
        SELECT block_number, toDateTime(block_date_time) AS block_date_time
        FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    s.first_block AS block_number,
    s.address AS address,
    b.block_date_time AS block_date_time,
    p.last.1 AS previous_block_number,
    p.last.2 AS previous_block_date_time
FROM signers AS s
INNER JOIN previous AS p ON p.address = s.address
INNER JOIN blocks AS b ON b.block_number = s.first_block
WHERE p.last.2 < b.block_date_time - INTERVAL 1 YEAR;

INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    blocks AS (
        SELECT block_number, toDateTime(block_date_time) AS block_date_time
        FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    s.address AS address,
    s.last_block AS block_number,
    b.block_date_time AS block_date_time
FROM (
    SELECT address, max(toUInt32(block_number)) AS last_block
    FROM {{ index .dep "{{external}}" "canonical_execution_nonce_diffs" "helpers" "from" }}
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND to_value > from_value
        AND (address, toUInt32(block_number)) GLOBAL NOT IN (
            SELECT contract_address, toUInt32(block_number)
            FROM {{ index .dep "{{external}}" "canonical_execution_contracts" "helpers" "from" }}
            WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
                AND meta_network_name = '{{ .env.NETWORK }}'
        )
    GROUP BY address
) AS s
INNER JOIN blocks AS b ON b.block_number = s.last_block
