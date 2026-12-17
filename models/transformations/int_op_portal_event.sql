---
table: int_op_portal_event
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
-- Every event an OptimismPortal in dim_bridge_contract emitted, with the fields
-- the withdrawal and deposit models need taken from its topics:
--   TransactionDeposited(address indexed from, address indexed to, uint256 indexed version, bytes opaqueData)
--   WithdrawalProven(bytes32 indexed withdrawalHash, address indexed from, address indexed to)
--   WithdrawalProvenExtension1(bytes32 indexed withdrawalHash, address indexed proofSubmitter)
--   WithdrawalFinalized(bytes32 indexed withdrawalHash, bool success)
-- Other events keep their signature hash, topic3 and data for later decoding.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
portals AS (
    SELECT DISTINCT address, chain
    FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
    WHERE role = 'portal' AND protocol = 'op_stack'
),
logs AS (
    SELECT
        block_number,
        transaction_index,
        transaction_hash,
        log_index,
        address,
        topic0,
        topic1,
        topic2,
        topic3,
        data
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND address GLOBAL IN (SELECT address FROM portals)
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
    p.chain AS chain,
    toUInt32(l.block_number) AS block_number,
    b.block_date_time AS block_date_time,
    toUInt32(l.transaction_index) AS transaction_index,
    l.transaction_hash AS transaction_hash,
    l.log_index AS log_index,
    l.address AS portal,
    multiIf(
        l.topic0 = '0xb3813568d9991fc951961fcb4c784893574240a28925604d09fc577c55bb7c32', 'transaction_deposited',
        l.topic0 = '0x67a6208cfcc0801d50f6cbe764733f4fddf66ac0b04442061a8a8c0cb6b63f62', 'withdrawal_proven',
        l.topic0 = '0x798f9f13695f8f045aa5f80ed8efebb695f3c7fe65da381969f2f28bf3c60b97', 'withdrawal_proven_extension1',
        l.topic0 = '0xdb5c7652857aa163daadd670e116628fb42e869d8ac4251ef8971d9e5727df1b', 'withdrawal_finalized',
        l.topic0 = '0xbc7cd75a20ee27fd9adebab32041f755214dbc6bffa90cc0225b39da2e5c2d3b', 'upgraded',
        'other'
    ) AS event_name,
    if(
        event_name IN ('withdrawal_proven', 'withdrawal_proven_extension1', 'withdrawal_finalized'),
        CAST(lower(assumeNotNull(l.topic1)) AS Nullable(FixedString(66))),
        NULL
    ) AS withdrawal_hash,
    multiIf(
        event_name = 'transaction_deposited', lower(concat('0x', substring(assumeNotNull(l.topic1), 27, 40))),
        event_name = 'withdrawal_proven', lower(concat('0x', substring(assumeNotNull(l.topic2), 27, 40))),
        NULL
    ) AS from_address,
    multiIf(
        event_name = 'transaction_deposited', lower(concat('0x', substring(assumeNotNull(l.topic2), 27, 40))),
        event_name = 'withdrawal_proven', lower(concat('0x', substring(assumeNotNull(l.topic3), 27, 40))),
        NULL
    ) AS to_address,
    if(
        event_name = 'withdrawal_proven_extension1',
        lower(concat('0x', substring(assumeNotNull(l.topic2), 27, 40))),
        NULL
    ) AS proof_submitter,
    if(
        event_name = 'withdrawal_finalized',
        substring(assumeNotNull(l.data), 66, 1) = '1',
        NULL
    ) AS success,
    l.topic0 AS topic0,
    l.topic3 AS topic3,
    l.data AS data
FROM logs AS l
GLOBAL INNER JOIN portals AS p ON l.address = p.address
GLOBAL INNER JOIN blocks AS b ON l.block_number = b.block_number
WHERE l.topic1 IS NOT NULL OR l.topic0 NOT IN (
    '0xb3813568d9991fc951961fcb4c784893574240a28925604d09fc577c55bb7c32',
    '0x67a6208cfcc0801d50f6cbe764733f4fddf66ac0b04442061a8a8c0cb6b63f62',
    '0x798f9f13695f8f045aa5f80ed8efebb695f3c7fe65da381969f2f28bf3c60b97',
    '0xdb5c7652857aa163daadd670e116628fb42e869d8ac4251ef8971d9e5727df1b'
)
