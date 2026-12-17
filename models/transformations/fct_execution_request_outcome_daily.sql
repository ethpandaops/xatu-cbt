---
table: fct_execution_request_outcome_daily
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
-- Daily counts of execution layer requests by type, outcome and rejection
-- reason, by the day the outcome was decided: the day of the first snapshot
-- after the block for withdrawal and consolidation requests, and the day a
-- deposit left the pending deposit queue (days or weeks after it was sent).
-- Pending requests are left out. Each run rewrites every day it touches, and
-- writes zeros for the outcomes those days had before but no longer have.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    day_start_date,
    request_type,
    status,
    rejection_reason,
    toUInt32(max(request_count)) AS request_count,
    toUInt32(max(validator_count)) AS validator_count,
    toUInt32(max(source_address_count)) AS source_address_count,
    toUInt64(max(applied_amount)) AS applied_amount
FROM (
    SELECT
        toDate(assumeNotNull(outcome_epoch_start_date_time)) AS day_start_date,
        request_type,
        status,
        rejection_reason,
        count() AS request_count,
        uniqExact(validator_pubkey) AS validator_count,
        uniqExactIf(source_address, source_address IS NOT NULL) AS source_address_count,
        sum(ifNull(applied_amount, 0)) AS applied_amount
    FROM {{ index .dep "{{transformation}}" "fct_execution_request_outcome" "helpers" "from" }} FINAL
    WHERE slot_start_date_time < toDateTime(toDate(fromUnixTimestamp({{ .bounds.end }}))) + INTERVAL 1 DAY
      AND outcome_epoch_start_date_time >= toDateTime(toDate(fromUnixTimestamp({{ .bounds.start }})))
      AND outcome_epoch_start_date_time < toDateTime(toDate(fromUnixTimestamp({{ .bounds.end }}))) + INTERVAL 1 DAY
      AND status != 'pending'
    GROUP BY day_start_date, request_type, status, rejection_reason
    UNION ALL
    SELECT day_start_date, request_type, status, rejection_reason, 0, 0, 0, 0
    FROM `{{ .self.database }}`.`{{ .self.table }}` FINAL
    WHERE day_start_date BETWEEN toDate(fromUnixTimestamp({{ .bounds.start }})) AND toDate(fromUnixTimestamp({{ .bounds.end }}))
)
GROUP BY day_start_date, request_type, status, rejection_reason
SETTINGS parallel_distributed_insert_select = 0
