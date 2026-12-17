---
table: int_rocketpool_network_balance
type: incremental
interval:
  type: block
  max: 50000
limits:
  min: 13330000
fill:
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 30s"
tags:
  - execution
  - rocketpool
dependencies:
  - "{{external}}.canonical_execution_logs"
  - "{{external}}.canonical_execution_block"
---
-- RocketNetworkBalances emits BalancesUpdated when the oracle DAO submits network balances. Each upgrade
-- deployed a new contract. Before Houston (block 20,123,922) the event is
-- BalancesUpdated(uint256 block, uint256 totalEth, uint256 stakingEth, uint256 rethSupply, uint256 time).
-- From Houston on it is BalancesUpdated(uint256 indexed block, uint256 slotTimestamp, uint256 totalEth,
-- uint256 stakingEth, uint256 rethSupply, uint256 blockTimestamp). Other contracts emit the same events.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toUInt64(if(
        l.topic0 = '0x7bbbb137fdad433d6168b1c75c714c72b8abe8d07460f0c0b433063e7bf1f394',
        reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(l.data), 3, 64)))),
        reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(l.topic1), 3))))
    )) AS balances_block_number,
    reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(l.data), 67, 64)))) AS total_eth_wei,
    reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(l.data), 131, 64)))) AS staking_eth_wei,
    reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(l.data), 195, 64)))) AS reth_supply_wei,
    if(reth_supply_wei = 0, 0, toFloat64(total_eth_wei) / toFloat64(reth_supply_wei)) AS share_rate,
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
    AND length(l.data) = 322
    AND (
        (
            l.address IN {{ if eq .env.NETWORK "mainnet" }}('0x138313f102ce9a0662f826fca977e3ab4d6e5539', '0x07fcabcbe4ff0d80c2b1eb42855c0131b6cba2f4'){{ else }}('') {{ end }}
            AND l.topic0 = '0x7bbbb137fdad433d6168b1c75c714c72b8abe8d07460f0c0b433063e7bf1f394'
        )
        OR (
            l.address IN {{ if eq .env.NETWORK "mainnet" }}('0x6cc65bf618f55ce2433f9d8d827fc44117d81399', '0x1d9f14c6bfd8358b589964bad8665add248e9473'){{ else }}('') {{ end }}
            AND l.topic0 = '0xdd27295717c4fbd48b1840f846e18be6f0b7bd6b55608e697e53b15848cecdf9'
            AND l.topic1 IS NOT NULL
        )
    );
