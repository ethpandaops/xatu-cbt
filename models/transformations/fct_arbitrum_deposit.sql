---
table: fct_arbitrum_deposit
type: incremental
interval:
  type: block
  max: 50000
fill:
  direction: "head"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 30s"
tags:
  - execution
  - bridge
  - arbitrum
dependencies:
  - "{{transformation}}.int_arbitrum_delayed_message"
---
-- One row per delayed inbox message that moves value into an Arbitrum chain:
--   token: a deposit through a gateway dim_bridge_contract lists, with the token, amount and accounts from its DepositInitiated event
--   eth: an eth_deposit message
--   retryable: ETH sent with a retryable, all of which reaches L2 as call value, fees or refunds
--   l2_transaction: ETH sent with an L1-funded L2 transaction
-- A DepositInitiated from an unregistered contract proves nothing about custody,
-- so its message is typed by the ETH it carries and keeps the claim in gateway.
-- eth_value is the ETH every row brought into the bridge, so a token deposit's
-- fees, and the ETH a WETH gateway unwrapped, are never lost or counted twice.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    chain,
    block_number,
    block_date_time,
    transaction_hash,
    log_index,
    if(is_token, token_address, NULL) AS token_address,
    if(is_token, assumeNotNull(token_amount), eth_value) AS amount,
    if(is_token, assumeNotNull(token_from), l1_sender) AS from_address,
    if(is_token, assumeNotNull(token_to), assumeNotNull(l2_to)) AS to_address,
    message_index,
    multiIf(
        is_token, 'token',
        kind_name = 'eth_deposit', 'eth',
        kind_name = 'submit_retryable', 'retryable',
        'l2_transaction'
    ) AS deposit_type,
    eth_value,
    gateway,
    gateway_registered
FROM (
    SELECT
        *,
        ifNull(gateway_registered, false) AS is_token
    FROM {{ index .dep "{{transformation}}" "int_arbitrum_delayed_message" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
)
WHERE is_token
    OR (kind_name IN ('eth_deposit', 'submit_retryable', 'l2_funded_by_l1') AND l2_to IS NOT NULL AND eth_value > 0)
