---
table: int_op_standard_bridge_transfer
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
dependencies:
  - "{{external}}.canonical_execution_logs"
  - "{{external}}.canonical_execution_block"
  - "{{transformation}}.dim_bridge_contract"
---
-- ETH and ERC-20 transfers through the OP Stack L1StandardBridges in
-- dim_bridge_contract, from the events every bridge version emits, before and
-- after Bedrock:
--   ETHDepositInitiated(address indexed from, address indexed to, uint256 amount, bytes extraData)
--   ERC20DepositInitiated(address indexed l1Token, address indexed l2Token, address indexed from, address to, uint256 amount, bytes extraData)
--   ETHWithdrawalFinalized(address indexed from, address indexed to, uint256 amount, bytes extraData)
--   ERC20WithdrawalFinalized(address indexed l1Token, address indexed l2Token, address indexed from, address to, uint256 amount, bytes extraData)
-- Since Bedrock the bridge also emits ETHBridgeInitiated, ERC20BridgeInitiated,
-- ETHBridgeFinalized and ERC20BridgeFinalized for the same transfers, so those
-- are left out to count each transfer once.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
bridges AS (
    SELECT DISTINCT address, chain
    FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
    WHERE role = 'l1_standard_bridge' AND protocol = 'op_stack'
),
logs AS (
    SELECT block_number, transaction_index, transaction_hash, log_index, address, topic0, topic1, topic2, topic3, data
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND address GLOBAL IN (SELECT address FROM bridges)
        AND topic0 IN (
            '0x35d79ab81f2b2017e19afb5c5571778877782d7a8786f5907f93b0f4702f4f23',
            '0x718594027abd4eaed59f95162563e0cc6d0e8d5b86b1c7be8b1b0ac3343d0396',
            '0x2ac69ee804d9a7a0984249f508dfab7cb2534b465b6ce1580f99a38ba9c5e631',
            '0x3ceee06c1e37648fcbb6ed52e17b3e1f275a1f8c7b22a84b2b84732431e046b3'
        )
        AND topic1 IS NOT NULL AND topic2 IS NOT NULL
),
blocks AS (
    SELECT block_number, block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND block_number GLOBAL IN (SELECT block_number FROM logs)
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    br.chain AS chain,
    if(l.topic0 IN (
        '0x35d79ab81f2b2017e19afb5c5571778877782d7a8786f5907f93b0f4702f4f23',
        '0x718594027abd4eaed59f95162563e0cc6d0e8d5b86b1c7be8b1b0ac3343d0396'
    ), 'deposit', 'withdrawal') AS direction,
    toUInt32(l.block_number) AS block_number,
    b.block_date_time AS block_date_time,
    toUInt32(l.transaction_index) AS transaction_index,
    l.transaction_hash AS transaction_hash,
    l.log_index AS log_index,
    l.address AS bridge,
    if(is_erc20, lower(concat('0x', substring(assumeNotNull(l.topic1), 27, 40))), NULL) AS token_address,
    if(is_erc20, lower(concat('0x', substring(assumeNotNull(l.topic2), 27, 40))), NULL) AS l2_token_address,
    reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(l.data), if(is_erc20, 67, 3), 64)))) AS amount,
    lower(concat('0x', substring(assumeNotNull(if(is_erc20, l.topic3, l.topic1)), 27, 40))) AS from_address,
    if(
        is_erc20,
        lower(concat('0x', substring(assumeNotNull(l.data), 27, 40))),
        lower(concat('0x', substring(assumeNotNull(l.topic2), 27, 40)))
    ) AS to_address
FROM (
    SELECT *, topic0 IN (
        '0x718594027abd4eaed59f95162563e0cc6d0e8d5b86b1c7be8b1b0ac3343d0396',
        '0x3ceee06c1e37648fcbb6ed52e17b3e1f275a1f8c7b22a84b2b84732431e046b3'
    ) AS is_erc20
    FROM logs
    WHERE NOT is_erc20 OR topic3 IS NOT NULL
) AS l
GLOBAL INNER JOIN bridges AS br ON br.address = l.address
GLOBAL INNER JOIN blocks AS b ON b.block_number = l.block_number
