---
table: int_chainlink_feed_aggregator
type: incremental
interval:
  type: block
  max: 50000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1m"
tags:
  - execution
  - chainlink
  - price
dependencies:
  - "{{external}}.canonical_execution_storage_diffs"
---
-- The aggregator behind each Chainlink feed in CHAINLINK_PRICE_FEEDS ("name:proxy:decimals,..."),
-- and when it took over. A feed's address is its proxy, and the proxy emits no event when its
-- aggregator changes, so each change is read from the proxy's storage: slot 2 holds its
-- current phase as [10 zero bytes][aggregator address][uint16 phase id], written first by the
-- proxy's constructor. Tail fill keeps every phase before a block stored once that block is.
INSERT INTO
  `{{ .self.database }}`.`{{ .self.table }}`
WITH
    feeds AS (
        SELECT lower(splitByChar(':', entry)[2]) AS proxy
        FROM (SELECT arrayJoin(splitByChar(',', '{{ default "" .env.CHAINLINK_PRICE_FEEDS }}')) AS entry)
        WHERE entry != ''
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    address AS proxy,
    toUInt32(block_number) AS block_number,
    toUInt32(transaction_index) AS transaction_index,
    internal_index,
    concat('0x', substring(to_value, 23, 40)) AS aggregator,
    reinterpretAsUInt16(reverse(unhex(substring(to_value, 63, 4)))) AS phase_id
FROM {{ index .dep "{{external}}" "canonical_execution_storage_diffs" "helpers" "from" }}
WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
    AND meta_network_name = '{{ .env.NETWORK }}'
    AND slot = '0x0000000000000000000000000000000000000000000000000000000000000002'
    AND address GLOBAL IN (SELECT proxy FROM feeds)
