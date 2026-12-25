---
table: int_privacy_pool_token_flow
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
  - privacy_pool
dependencies:
  - "{{external}}.canonical_execution_logs"
  - "{{external}}.canonical_execution_erc20_transfers"
  - "{{external}}.canonical_execution_block"
---
-- ERC-20 tokens that moved into and out of Railgun, Tornado Cash's token pools and 0xbow's Privacy Pools, one row
-- per transaction, contract and token, next to the amounts the contract's own events record.
--
-- Token movements come from Transfer events, which the token emits:
--   inflow and outflow
-- Recorded amounts come from the contract's events:
--   Tornado Cash   Deposit(bytes32 indexed commitment, uint32 leafIndex, uint256 timestamp)
--                  Withdrawal(address to, bytes32 nullifierHash, address indexed relayer, uint256 fee)
--                  each for the pool's fixed amount, the relayer's fee included
--   Privacy Pools  Deposited(address indexed depositor, uint256 commitment, uint256 label, uint256 value, uint256 precommitment)
--                  Withdrawn(address indexed processooor, uint256 value, uint256 spentNullifier, uint256 newCommitment)
--                  Ragequit(address indexed ragequitter, uint256 commitment, uint256 label, uint256 value)
--   Railgun        Shield, whose commitments hold (bytes32 npk, (uint8 tokenType, address token, uint256 subID), uint120 value),
--                  with and without its later list of fees
--                  Unshield(address to, (uint8 tokenType, address token, uint256 subID), uint256 amount, uint256 fee)
-- Railgun's events before block 16,076,984 have another format, so its recorded amounts are NULL there.
--
-- A token contract can emit a Transfer that names one of these contracts without moving anything, so a token the
-- contract never recorded says nothing about it. ERC-721 and ERC-1155 tokens in Railgun are left out.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
(d, n) -> reinterpretAsUInt256(reverse(unhex(substring(d, 3 + 64 * n, 64)))) AS word,
'0xfa7093cdd9ee6932b4eb2c9e1cde7ce00b1fa4b9' AS railgun,
pools AS (
    SELECT protocol, pool_address, token_address, payout
    FROM values(
        'protocol String, pool_address String, token_address String, payout UInt256',
        ('railgun', '0xfa7093cdd9ee6932b4eb2c9e1cde7ce00b1fa4b9', '', '0'),
        ('tornado_cash', '0xd4b88df4d29f5cedd6857912842cff3b20c8cfa3', '0x6b175474e89094c44da98b954eedeac495271d0f', '100000000000000000000'),
        ('tornado_cash', '0xfd8610d20aa15b7b2e3be39b396a1bc3516c7144', '0x6b175474e89094c44da98b954eedeac495271d0f', '1000000000000000000000'),
        ('tornado_cash', '0x07687e702b410fa43f4cb4af7fa097918ffd2730', '0x6b175474e89094c44da98b954eedeac495271d0f', '10000000000000000000000'),
        ('tornado_cash', '0x23773e65ed146a459791799d01336db287f25334', '0x6b175474e89094c44da98b954eedeac495271d0f', '100000000000000000000000'),
        ('tornado_cash', '0x22aaa7720ddd5388a3c0a3333430953c68f1849b', '0x5d3a536e4d6dbd6114cc1ead35777bab948e3643', '500000000000'),
        ('tornado_cash', '0x03893a7c7463ae47d46bc7f091665f1893656003', '0x5d3a536e4d6dbd6114cc1ead35777bab948e3643', '5000000000000'),
        ('tornado_cash', '0x2717c5e28cf931547b621a5dddb772ab6a35b701', '0x5d3a536e4d6dbd6114cc1ead35777bab948e3643', '50000000000000'),
        ('tornado_cash', '0xd21be7248e0197ee08e0c20d4a96debdac3d20af', '0x5d3a536e4d6dbd6114cc1ead35777bab948e3643', '500000000000000'),
        ('tornado_cash', '0xaeaac358560e11f52454d997aaff2c5731b6f8a6', '0x39aa39c021dfbae8fac545936693ac917d5e7563', '500000000000'),
        ('tornado_cash', '0xd96f2b1c14db8458374d9aca76e26c3d18364307', '0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48', '100000000'),
        ('tornado_cash', '0x4736dcf1b7a3d580672cce6e7c65cd5cc9cfba9d', '0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48', '1000000000'),
        ('tornado_cash', '0x169ad27a470d064dede56a2d3ff727986b15d52b', '0xdac17f958d2ee523a2206206994597c13d831ec7', '100000000'),
        ('tornado_cash', '0x0836222f2b2b24a3f36f98668ed8f0b38d1a872f', '0xdac17f958d2ee523a2206206994597c13d831ec7', '1000000000'),
        ('tornado_cash', '0x178169b423a011fff22b9e3f3abea13414ddd0f1', '0x2260fac5e5542a773aa44fbcfedf7c193bc2c599', '10000000'),
        ('tornado_cash', '0x610b717796ad172b316836ac95a2ffad065ceab4', '0x2260fac5e5542a773aa44fbcfedf7c193bc2c599', '100000000'),
        ('tornado_cash', '0xbb93e510bbcd0b7beb5a853875f9ec60275cf498', '0x2260fac5e5542a773aa44fbcfedf7c193bc2c599', '1000000000'),
        -- From PoolRegistered(address pool, address asset, uint256 scope) of 0xbow's Entrypoint,
        -- 0x6818809eefce719e480a7526d76bd3e561526b46.
        ('privacy_pools', '0x05e4dbd71b56861eed2aaa12d00a797f04b5d3c0', '0xdc035d45d973e3ec169d2276ddab16f1e407384f', '0'),
        ('privacy_pools', '0xbbda2173cdfea1c3bd7f2908798f1265301d750c', '0xa3931d71877c0e7a3148cb7eb4463524fec27fbd', '0'),
        ('privacy_pools', '0x1c31c03b8cb2ee674d0f11de77135536db828257', '0x6b175474e89094c44da98b954eedeac495271d0f', '0'),
        ('privacy_pools', '0xe859c0bd25f260baee534fb52e307d3b64d24572', '0xdac17f958d2ee523a2206206994597c13d831ec7', '0'),
        ('privacy_pools', '0xb419c2867ab3cbc78921660cb95150d95a94ce86', '0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48', '0'),
        ('privacy_pools', '0x1a604e9dfa0efdc7ffda378af16cb81243b61633', '0x7f39c581f595b53c5cb19bd0b3f8da6c935e2ca0', '0'),
        ('privacy_pools', '0xf973f4b180a568157cd7a0e6006449139e6bfc32', '0x2260fac5e5542a773aa44fbcfedf7c193bc2c599', '0'),
        ('privacy_pools', '0xe6d36b33b00a7c0cb0c2a8d39d07e7db0c526abc', '0x4c9edd5852cd905f086c759e8383e09bff1e68b3', '0'),
        ('privacy_pools', '0xc0a8bc0f4f982b4d4f1ffae8f4fccb58c9b29c98', '0x8d0d000ee44948fc98c9b98a4fa4921476f08b0d', '0'),
        ('privacy_pools', '0xc6c769fac7aabeadd31a03fae5ca0ec5b4c50f84', '0xcacd6fd266af91b8aed52accc382b4e165586e29', '0'),
        ('privacy_pools', '0x7d2959bcfb936a84531518e8391ddba844e03ebe', '0xdcee70654261af21c44c093c300ed3bb97b78192', '0'),
        ('privacy_pools', '0xd14f4b36e1d1d98c218db782c49149876042bc56', '0x085780639cc2cacd35e474e71f4d000e2405d8f6', '0'),
        ('privacy_pools', '0xb4b5fd38fd4788071d7287e3cb52948e0d10b23e', '0x6440f144b7e50d6a8439336510312d2f54beb01d', '0')
    )
),
events AS (
    SELECT block_number, transaction_index, transaction_hash, address, topic0, assumeNotNull(data) AS data
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND address GLOBAL IN (SELECT pool_address FROM pools)
        AND topic0 IN (
            '0xa945e51eec50ab98c161376f0db4cf2aeba3ec92755fe2fcd388bdbbb80ff196',
            '0xe9e508bad6d4c3227e881ca19068f099da81b5164dd6d62b2eaf1e8bc6c34931',
            '0xe3b53cd1a44fbf11535e145d80b8ef1ed6d57a73bf5daa7e939b6b01657d6549',
            '0x75e161b3e824b114fc1a33274bd7091918dd4e639cede50b78b15a4eea956a21',
            '0xd2b3e868ae101106371f2bd93abc8d5a4de488b9fe47ed122c23625aa7172f13',
            '0xc3821e11e71307afd1d94a490660178ff37aefdd3c0514e5dd08937bd7024f34',
            '0x3a5b9dc26075a3801a6ddccf95fec485bb7500a91b44cec1add984c21ee6db3b',
            '0xd93cf895c7d5b2cd7dc7a098b678b3089f37d91f48d9b83a0800a91cbdf05284'
        )
        AND data IS NOT NULL
),
recorded AS (
    SELECT
        e.block_number AS block_number,
        e.transaction_index AS transaction_index,
        e.transaction_hash AS transaction_hash,
        e.address AS pool_address,
        p.token_address AS token_address,
        multiIf(
            e.topic0 = '0xa945e51eec50ab98c161376f0db4cf2aeba3ec92755fe2fcd388bdbbb80ff196', p.payout,
            e.topic0 = '0xe3b53cd1a44fbf11535e145d80b8ef1ed6d57a73bf5daa7e939b6b01657d6549', word(e.data, 2),
            toUInt256(0)
        ) AS amount_in,
        multiIf(
            e.topic0 = '0xe9e508bad6d4c3227e881ca19068f099da81b5164dd6d62b2eaf1e8bc6c34931', p.payout,
            e.topic0 = '0x75e161b3e824b114fc1a33274bd7091918dd4e639cede50b78b15a4eea956a21', word(e.data, 0),
            e.topic0 = '0xd2b3e868ae101106371f2bd93abc8d5a4de488b9fe47ed122c23625aa7172f13', word(e.data, 2),
            toUInt256(0)
        ) AS amount_out
    FROM events AS e
    GLOBAL INNER JOIN pools AS p ON p.pool_address = e.address
    WHERE e.address != railgun
    UNION ALL
    SELECT
        block_number, transaction_index, transaction_hash, address,
        lower(concat('0x', substring(data, 3 + 64 * 2 + 24, 40))),
        toUInt256(0),
        word(data, 4) + word(data, 5)
    FROM events
    WHERE address = railgun
        AND topic0 = '0xd93cf895c7d5b2cd7dc7a098b678b3089f37d91f48d9b83a0800a91cbdf05284'
        AND word(data, 1) = 0
    UNION ALL
    SELECT
        block_number, transaction_index, transaction_hash, address,
        lower(concat('0x', substring(data, 3 + 64 * (item + 2) + 24, 40))),
        word(data, item + 4),
        toUInt256(0)
    FROM (
        SELECT
            block_number, transaction_index, transaction_hash, address, data,
            toUInt64(word(data, 2) / 32) AS list,
            arrayJoin(arrayMap(i -> list + 1 + 5 * i, range(toUInt64(word(data, list))))) AS item
        FROM events
        WHERE address = railgun
            AND topic0 IN (
                '0xc3821e11e71307afd1d94a490660178ff37aefdd3c0514e5dd08937bd7024f34',
                '0x3a5b9dc26075a3801a6ddccf95fec485bb7500a91b44cec1add984c21ee6db3b'
            )
    )
    WHERE word(data, item + 1) = 0
),
transfers AS (
    SELECT
        block_number,
        any(transaction_index) AS transaction_index,
        transaction_hash,
        any(erc20) AS token,
        any(from_address) AS sender,
        any(to_address) AS recipient,
        any(value) AS amount
    FROM {{ index .dep "{{external}}" "canonical_execution_erc20_transfers" "helpers" "from" }}
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND (
            from_address GLOBAL IN (SELECT pool_address FROM pools)
            OR to_address GLOBAL IN (SELECT pool_address FROM pools)
        )
        -- EIP-7708 ETH transfer logs come from the system address and share the ERC20 Transfer signature.
        AND erc20 != '0xfffffffffffffffffffffffffffffffffffffffe'
    GROUP BY block_number, transaction_hash, log_index
),
flows AS (
    SELECT
        block_number, transaction_index, transaction_hash, pool_address, token_address,
        toUInt256(0) AS moved_in, toUInt256(0) AS moved_out, amount_in, amount_out
    FROM recorded
    UNION ALL
    SELECT block_number, transaction_index, transaction_hash, holder, token, moved_in, moved_out, toUInt256(0), toUInt256(0)
    FROM transfers
    ARRAY JOIN
        [recipient, sender] AS holder,
        [amount, toUInt256(0)] AS moved_in,
        [toUInt256(0), amount] AS moved_out
    WHERE holder GLOBAL IN (SELECT pool_address FROM pools)
),
blocks AS (
    SELECT block_number, block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toUInt32(f.block_number) AS block_number,
    any(b.block_date_time) AS block_date_time,
    toUInt32(any(f.transaction_index)) AS transaction_index,
    f.transaction_hash AS transaction_hash,
    any(p.protocol) AS protocol,
    f.pool_address AS pool_address,
    f.token_address AS token_address,
    sum(f.moved_in) AS inflow,
    sum(f.moved_out) AS outflow,
    if(f.pool_address = railgun AND f.block_number < 16076984, NULL, sum(f.amount_in)) AS recorded_inflow,
    if(f.pool_address = railgun AND f.block_number < 16076984, NULL, sum(f.amount_out)) AS recorded_outflow
FROM flows AS f
GLOBAL INNER JOIN pools AS p ON p.pool_address = f.pool_address
GLOBAL INNER JOIN blocks AS b ON b.block_number = f.block_number
GROUP BY f.block_number, f.transaction_hash, f.pool_address, f.token_address
