---
table: int_chainlink_answer
type: incremental
interval:
  type: block
  max: 50000
fill:
  direction: "head"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 10s"
tags:
  - execution
  - chainlink
  - price
dependencies:
  - "{{external}}.canonical_execution_logs"
---
-- Every answer a Chainlink aggregator published, from its AnswerUpdated(int256 indexed current,
-- uint256 indexed roundId, uint256 updatedAt) events. Aggregators do not say which feed they serve;
-- int_chainlink_feed_aggregator maps a feed's proxy to the aggregator behind it over time.
INSERT INTO
  `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    address AS aggregator,
    toUInt32(block_number) AS block_number,
    toUInt32(transaction_index) AS transaction_index,
    log_index,
    toUInt64(reinterpretAsUInt256(reverse(unhex(substring(topic2, 3))))) AS round_id,
    reinterpretAsInt256(reverse(unhex(substring(topic1, 3)))) AS answer,
    toDateTime(toUInt32(reinterpretAsUInt256(reverse(unhex(substring(data, 3)))))) AS updated_at
FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }}
WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
    AND meta_network_name = '{{ .env.NETWORK }}'
    AND topic0 = '0x0559884fd3a460db3073b7fc896cc77986f16e378210ded43186175bf646fc5f'
    AND length(topic1) = 66
    AND length(topic2) = 66
    AND length(data) = 66
