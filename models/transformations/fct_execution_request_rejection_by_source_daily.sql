---
table: fct_execution_request_rejection_by_source_daily
type: incremental
interval:
  type: slot
  max: 604800
fill:
  buffer: 3600
schedules:
  forwardfill: "@every 1h"
  backfill: "@every 30s"
tags:
  - daily
  - validator
  - execution_request
dependencies:
  - "{{transformation}}.fct_execution_request_outcome"
---
-- Daily rejected withdrawal and consolidation requests per source address (the
-- address that called the EIP-7002 or EIP-7251 system contract), by type and
-- rejection reason, by the day of the first snapshot after the block. Deposits
-- have no source address and are left out. Each run rewrites every day it
-- touches, and writes zeros for the rows those days had before but no longer
-- have.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    day_start_date,
    source_address,
    request_type,
    rejection_reason,
    toUInt32(max(request_count)) AS request_count,
    toUInt32(max(validator_count)) AS validator_count
FROM (
    SELECT
        toDate(assumeNotNull(outcome_epoch_start_date_time)) AS day_start_date,
        assumeNotNull(source_address) AS source_address,
        request_type,
        rejection_reason,
        count() AS request_count,
        uniqExact(validator_pubkey) AS validator_count
    FROM {{ index .dep "{{transformation}}" "fct_execution_request_outcome" "helpers" "from" }} FINAL
    WHERE slot_start_date_time >= toDateTime(toDate(fromUnixTimestamp({{ .bounds.start }}))) - INTERVAL 1 HOUR
      AND slot_start_date_time < toDateTime(toDate(fromUnixTimestamp({{ .bounds.end }}))) + INTERVAL 1 DAY
      AND outcome_epoch_start_date_time >= toDateTime(toDate(fromUnixTimestamp({{ .bounds.start }})))
      AND outcome_epoch_start_date_time < toDateTime(toDate(fromUnixTimestamp({{ .bounds.end }}))) + INTERVAL 1 DAY
      AND status = 'rejected'
      AND source_address IS NOT NULL
    GROUP BY day_start_date, source_address, request_type, rejection_reason
    UNION ALL
    SELECT day_start_date, source_address, request_type, rejection_reason, 0, 0
    FROM `{{ .self.database }}`.`{{ .self.table }}` FINAL
    WHERE day_start_date BETWEEN toDate(fromUnixTimestamp({{ .bounds.start }})) AND toDate(fromUnixTimestamp({{ .bounds.end }}))
)
GROUP BY day_start_date, source_address, request_type, rejection_reason
SETTINGS parallel_distributed_insert_select = 0
