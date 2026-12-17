---
table: int_layerzero_oft_adapter_transfer
type: incremental
interval:
  type: block
  max: 50000
fill:
  direction: "tail"
  allow_gap_skipping: false
limits:
  min: 19093715
schedules:
  forwardfill: "@every 1m"
tags:
  - execution
  - bridge
  - layerzero
dependencies:
  - "{{external}}.canonical_execution_erc20_transfers"
  - "{{external}}.canonical_execution_block"
  - "{{transformation}}.int_layerzero_oft_transfer"
---
-- Every movement of the token a LayerZero OFT adapter holds into or out of it,
-- one row per transfer and adapter. An adapter is an OFT contract that locked
-- or released a token other than its own in int_layerzero_oft_transfer, such
-- as an OFTAdapter or a Stargate pool, and a token it did so with.
--
-- kind is lock or release for the transfer int_layerzero_oft_transfer matched
-- to an OFTSent or OFTReceived, and other for everything else: liquidity added
-- or removed, tokens sent to the adapter directly, fees and rescues.
--
-- Adapters are only known once they bridge, and an adapter can be funded just
-- before its first transfer, so for adapters first seen in this run's blocks
-- the 50,400 blocks (about a week) before them are read too. Funding earlier
-- than that is missed. Both this model and int_layerzero_oft_transfer fill
-- forward from LayerZero v2's start, so every adapter that bridged before this
-- run's blocks is known.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
adapters AS (
    SELECT
        oft AS adapter,
        assumeNotNull(token) AS token,
        min(block_number) AS first_block_number
    FROM {{ index .dep "{{transformation}}" "int_layerzero_oft_transfer" "helpers" "from" }} FINAL
    WHERE mechanism IN ('lock', 'release')
    GROUP BY oft, token
),
new_adapters AS (
    SELECT adapter, token
    FROM adapters
    WHERE first_block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
),
transfers AS (
    SELECT
        block_number,
        transaction_index,
        transaction_hash,
        log_index,
        erc20,
        from_address,
        to_address,
        value
    FROM {{ index .dep "{{external}}" "canonical_execution_erc20_transfers" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND (
            (erc20, to_address) GLOBAL IN (SELECT token, adapter FROM adapters)
            OR (erc20, from_address) GLOBAL IN (SELECT token, adapter FROM adapters)
        )
    UNION ALL
    SELECT
        block_number,
        transaction_index,
        transaction_hash,
        log_index,
        erc20,
        from_address,
        to_address,
        value
    FROM {{ index .dep "{{external}}" "canonical_execution_erc20_transfers" "helpers" "from" }} FINAL
    WHERE (SELECT count() FROM new_adapters) > 0
        AND block_number BETWEEN greatest({{ .bounds.start }}, 50400) - 50400 AND {{ .bounds.start }} - 1
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND (
            (erc20, to_address) GLOBAL IN (SELECT token, adapter FROM new_adapters)
            OR (erc20, from_address) GLOBAL IN (SELECT token, adapter FROM new_adapters)
        )
),
legs AS (
    SELECT
        t.*,
        leg.1 AS adapter,
        leg.2 AS direction
    FROM transfers AS t
    ARRAY JOIN [(t.to_address, 'in'), (t.from_address, 'out')] AS leg
    WHERE t.from_address != t.to_address
        AND (t.erc20, leg.1) GLOBAL IN (SELECT token, adapter FROM adapters)
),
bridged AS (
    SELECT transaction_hash, assumeNotNull(token_log_index) AS log_index, oft AS adapter, direction
    FROM {{ index .dep "{{transformation}}" "int_layerzero_oft_transfer" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN greatest({{ .bounds.start }}, 50400) - 50400 AND {{ .bounds.end }}
        AND mechanism IN ('lock', 'release')
),
blocks AS (
    SELECT block_number, block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN greatest({{ .bounds.start }}, 50400) - 50400 AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND block_number GLOBAL IN (SELECT block_number FROM legs)
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toUInt32(l.block_number) AS block_number,
    b.block_date_time AS block_date_time,
    toUInt32(l.transaction_index) AS transaction_index,
    l.transaction_hash AS transaction_hash,
    toUInt32(l.log_index) AS log_index,
    l.adapter AS adapter,
    l.erc20 AS token,
    l.direction AS direction,
    multiIf(
        br.transaction_hash IS NULL, 'other',
        l.direction = 'in', 'lock',
        'release'
    ) AS kind,
    if(l.direction = 'in', l.from_address, l.to_address) AS counterparty,
    l.value AS amount
FROM legs AS l
GLOBAL INNER JOIN blocks AS b ON l.block_number = b.block_number
GLOBAL LEFT JOIN bridged AS br
    ON br.transaction_hash = l.transaction_hash
    AND br.log_index = l.log_index
    AND br.adapter = l.adapter
    AND br.direction = if(l.direction = 'in', 'sent', 'received')
SETTINGS join_use_nulls = 1
