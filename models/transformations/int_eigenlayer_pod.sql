---
table: int_eigenlayer_pod
type: incremental
interval:
  type: block
  max: 50000
limits:
  min: 17445000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 30s"
tags:
  - execution
  - eigenlayer
dependencies:
  - "{{external}}.canonical_execution_logs"
  - "{{external}}.canonical_execution_block"
---
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    lower(concat('0x', substring(l.topic1, 27))) AS pod_address,
    lower(concat('0x', substring(l.topic2, 27))) AS pod_owner,
    l.block_number AS event_block_number,
    b.block_date_time AS event_date_time,
    l.transaction_hash,
    l.log_index
FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} AS l FINAL
GLOBAL INNER JOIN
(
    SELECT block_number, block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
) AS b ON l.block_number = b.block_number
WHERE l.block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
    AND l.meta_network_name = '{{ .env.NETWORK }}'
    -- EigenPodManager, PodDeployed(address indexed eigenPod, address indexed podOwner)
    AND l.address = '0x91e677b07f7af907ec9a428aafa9fc14a0d3a338'
    AND l.topic0 = '0x21c99d0db02213c32fff5b05cf0a718ab5f858802b91498f80d82270289d856a'
    AND l.topic1 IS NOT NULL
    AND l.topic2 IS NOT NULL;
