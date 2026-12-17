---
table: fct_lido_oracle_report
type: incremental
interval:
  type: block
  max: 50000
fill:
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 30s"
tags:
  - execution
  - lido
dependencies:
  - "{{external}}.canonical_execution_logs"
  - "{{external}}.canonical_execution_block"
---
-- The Lido contract, whose address differs per network, emits both events in the report transaction:
-- TokenRebased(uint256 indexed reportTimestamp, uint256 timeElapsed, uint256 preTotalShares, uint256 preTotalEther,
--              uint256 postTotalShares, uint256 postTotalEther, uint256 sharesMintedAsFees)
-- ETHDistributed(uint256 indexed reportTimestamp, uint256 preCLBalance, uint256 postCLBalance,
--                uint256 withdrawalsWithdrawn, uint256 executionLayerRewardsWithdrawn, uint256 postBufferedEther)
-- APR follows Lido's formula: the share rate's relative change over the report, scaled to a 365-day year.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH reports AS (
    SELECT
        assumeNotNull(topic1) AS report_topic,
        transaction_hash,
        any(block_number) AS report_block_number,
        anyIf(log_index, topic0 = '0xff08c3ef606d198e316ef5b822193c489965899eb4e3c248cea1a4626c3eda50') AS log_index,
        anyIf(assumeNotNull(data), topic0 = '0xff08c3ef606d198e316ef5b822193c489965899eb4e3c248cea1a4626c3eda50') AS rebased,
        anyIf(assumeNotNull(data), topic0 = '0x92dd3cb149a1eebd51fd8c2a3653fd96f30c4ac01d4f850fc16d46abd6c3e92f') AS distributed
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND lower(address) = {{ if eq .env.NETWORK "mainnet" }}'0xae7ab96520de3a18e5e111b5eaab095312d7fe84'{{ else if eq .env.NETWORK "hoodi" }}'0x3508a952176b3c15387c97be809eaffb1982176a'{{ else }}''{{ end }}
        AND topic1 IS NOT NULL
        AND (
            (topic0 = '0xff08c3ef606d198e316ef5b822193c489965899eb4e3c248cea1a4626c3eda50' AND length(data) = 386)
            OR (topic0 = '0x92dd3cb149a1eebd51fd8c2a3653fd96f30c4ac01d4f850fc16d46abd6c3e92f' AND length(data) = 322)
        )
    GROUP BY report_topic, transaction_hash
    HAVING countIf(topic0 = '0xff08c3ef606d198e316ef5b822193c489965899eb4e3c248cea1a4626c3eda50') = 1
        AND countIf(topic0 = '0x92dd3cb149a1eebd51fd8c2a3653fd96f30c4ac01d4f850fc16d46abd6c3e92f') = 1
),
decoded AS (
    SELECT
        report_topic,
        transaction_hash,
        report_block_number AS block_number,
        log_index,
        reinterpretAsUInt256(reverse(unhex(substring(rebased, 3, 64)))) AS time_elapsed,
        reinterpretAsUInt256(reverse(unhex(substring(rebased, 67, 64)))) AS pre_total_shares,
        reinterpretAsUInt256(reverse(unhex(substring(rebased, 131, 64)))) AS pre_total_ether,
        reinterpretAsUInt256(reverse(unhex(substring(rebased, 195, 64)))) AS post_total_shares,
        reinterpretAsUInt256(reverse(unhex(substring(rebased, 259, 64)))) AS post_total_ether,
        reinterpretAsUInt256(reverse(unhex(substring(rebased, 323, 64)))) AS shares_minted_as_fees,
        reinterpretAsUInt256(reverse(unhex(substring(distributed, 3, 64)))) AS pre_cl_balance,
        reinterpretAsUInt256(reverse(unhex(substring(distributed, 67, 64)))) AS post_cl_balance,
        reinterpretAsUInt256(reverse(unhex(substring(distributed, 131, 64)))) AS withdrawals_withdrawn,
        reinterpretAsUInt256(reverse(unhex(substring(distributed, 195, 64)))) AS el_rewards_withdrawn,
        reinterpretAsUInt256(reverse(unhex(substring(distributed, 259, 64)))) AS post_buffered_ether
    FROM reports
),
blocks AS (
    SELECT block_number, block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    fromUnixTimestamp(toUInt32(reinterpretAsUInt256(reverse(unhex(substring(r.report_topic, 3)))))) AS report_date_time,
    toUInt64(r.time_elapsed) AS time_elapsed_seconds,
    r.pre_total_ether AS pre_total_pooled_ether_wei,
    r.pre_total_shares,
    r.post_total_ether AS post_total_pooled_ether_wei,
    r.post_total_shares,
    r.shares_minted_as_fees,
    r.pre_cl_balance AS pre_cl_balance_wei,
    r.post_cl_balance AS post_cl_balance_wei,
    r.withdrawals_withdrawn AS withdrawals_withdrawn_wei,
    r.el_rewards_withdrawn AS el_rewards_withdrawn_wei,
    r.post_buffered_ether AS post_buffered_ether_wei,
    if(r.post_total_shares = 0, 0, toFloat64(r.post_total_ether) / toFloat64(r.post_total_shares)) AS share_rate,
    if(
        r.time_elapsed = 0 OR r.pre_total_shares = 0 OR r.pre_total_ether = 0,
        0,
        (share_rate / (toFloat64(r.pre_total_ether) / toFloat64(r.pre_total_shares)) - 1) * 31536000 / toFloat64(r.time_elapsed)
    ) AS apr,
    r.block_number AS event_block_number,
    b.block_date_time AS event_date_time,
    r.transaction_hash,
    r.log_index
FROM decoded AS r
GLOBAL INNER JOIN blocks AS b ON r.block_number = b.block_number;
