---
table: int_bridge_contract_change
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
-- Ownership, role, pause, Safe, initialization, configuration, custody-migration, verifier and safeguard events of
-- every contract in
-- dim_bridge_contract. int_bridge_contract_implementation follows EIP-1967 proxy upgrades and admin changes, so
-- Upgraded and AdminChanged are left to it. Each event names where its main address argument sits: topic1 to topic3, the first or
-- second data word, or arg0 for an event whose first argument is indexed in some contract versions and not in
-- others (OpenZeppelin Paused and Unpaused, Safe 1.3 owner and module events). Everything else stays in the
-- raw topics and data.
-- dim_bridge_contract is a scheduled model, so CBT does not wait for it. A range processed before it has run would
-- miss every contract for good, so this first statement fails the task, and CBT retries it, until it has. The registry
-- lists mainnet contracts only, so other networks run with no rows.
SELECT throwIf(
    (SELECT count() FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL) = 0
        AND '{{ .env.NETWORK }}' = 'mainnet',
    'dim_bridge_contract is empty, waiting for it to run'
);

INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    contracts AS (
        SELECT
            address,
            argMax(chain, start_block) AS chain,
            argMax(role, start_block) AS role
        FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
        GROUP BY address
    ),
    events AS (
        SELECT *
        FROM values(
            'topic0 String, event_name String, change_type String, new_address_from String, previous_address_from String',
            ('0x9e1ae22cdcb5e54aac52d5300febc530e4038351938887c72f1c1104ab6b29a9', 'disabled_proof_systems_set', 'safeguard', '', ''),
            ('0x1f5c872f1ea93c57e43112ea449ee19ef5754488b87627b4c52456b0e5a4109a', 'optimistic_mode_set', 'safeguard', '', ''),
            ('0x26cf5e39429c85f7657b1e1f24aa2eb5a5882942a3f4a0dcd42844579bf7850a', 'optimistic_mode_set', 'safeguard', '', ''),
            ('0x334fa04f09bf04163481cd42794a867682f0b5ccb521db4fc4dbcca8a1e755ac', 'optimistic_mode_set', 'safeguard', '', ''),
            ('0xd6756219c796b0d9bf065e40dcf1deea84ecb37744e35eb8ad8d89994bbfd0b5', 'enforced_batch_mode_set', 'safeguard', '', ''),
            ('0x0f2c4300ff069aca82562a75dec8160a0c2c0753745a6a5a6ea7b681bfb36416', 'finalization_period_seconds_set', 'safeguard', '', ''),
            ('0xbc3dc0cb5c15c51c81316450d44048838bb478b9809447d01c766a06f3e9f2c8', 'withdrawal_limit_set', 'safeguard', '', ''),
            ('0xaa337f05ccfd81fbc39fbd530f908f063cacff0447b474391f34ea4c0bd5b6ad', 'state_root_set', 'safeguard', '', ''),
            ('0x0243549a92b2412f7a3caf7a2e56d65b8821b91345363faa5f57195384065fcc', 'verifier_set', 'verifier', 'topic2', 'topic1'),
            ('0x4a29db3fc6b42bda201e4b4d69ce8d575eeeba5f153509c0d0a342af0f1bd021', 'verifier_set', 'verifier', 'topic1', 'data0'),
            ('0x390b73b2b067afcef04d30b573e4590c6e565519e370927dd777ca0ce8a55db0', 'verification_key_set', 'verifier', '', ''),
            ('0xbf8cab6317796bfa97fea82b6d27c9542a08fa0821813cf2a57e7cff7fdc8156', 'verification_key_set', 'verifier', '', ''),
            ('0x52167a3cea00e603c8c3bd1255523acd48319a62eea0c640241e0adf35589fe8', 'verification_key_set', 'verifier', '', ''),
            ('0x5df38d395edc15b669d646569bd015513395070b5b4deb8a16300abb060d1b5a', 'prover_set', 'role', 'topic1', ''),
            ('0x967f99d5d403870e4356ff46556df3a6b6ba1f50146639aaedfb9f248eb8661e', 'prover_set', 'role', 'topic1', ''),
            ('0x32ce8b9c78b6dde5cd67cefce5bdd445bfb4797e18388b89b5abd11bc8d88fa0', 'prover_set', 'role', 'topic1', ''),
            ('0x87b829356b3403d36217eff1f66ee48eacd0a69015153aba4f0de29fe5340c30', 'diamond_cut', 'upgrade', '', ''),
            ('0x534f879afd40abb4e39f8e1b77a316be4c8e3521d9cf5a3a3db8959d574d4559', 'paused', 'pause', 'data0', ''),
            ('0x36287ed6be33e8d1abe33ad8d38ab23b67a5126b7140660a8a25920bdc30a199', 'paused', 'pause', 'data0', ''),
            ('0xd071d2b85dec4489435b541d2f0e2570db09b09db9efd8703948d44a433df65a', 'unpaused', 'pause', 'data0', ''),
            ('0x3ddaeb19197ed3b5334f4c1cd5716f663d0f6dce30c52800bd1674da0b88e87a', 'unpaused', 'pause', '', ''),
            ('0xff513d80e2c7fa487608f70a618dfbc0cf415699dc69588c747e8c71566c88de', 'implementation_set', 'upgrade', 'topic1', ''),
            ('0x9416a153a346f93d95f94b064ae3f148b6460473c6e82b3f9fc2521b873fcd6c', 'address_set', 'upgrade', 'data0', 'data1'),
            ('0x8be0079c531659141344cd1fd0a4f28419497f9722a3daafe3b4186f6b6457e0', 'ownership_transferred', 'admin', 'topic2', 'topic1'),
            ('0x9465fa0c962cc76958e6373a993326400c1c94f8be2fe3a952adfa7f60b2ea26', 'added_owner', 'admin', 'arg0', ''),
            ('0xf8d49fc529812e9a7c5c50e69c20f0dccc0db8fa95c98bc58cc9a4f1c1299eaf', 'removed_owner', 'admin', '', 'arg0'),
            ('0x38d16b8cac22d99fc7c124b9cd0de2d3fa1faef420bfe791d8c362d765e22700', 'ownership_transfer_started', 'admin', 'topic2', 'topic1'),
            ('0x5ac6c46c93c8d0e53714ba3b53db3e7c046da994313d7ed0d192028bc7c228b0', 'changed_fallback_handler', 'admin', 'arg0', ''),
            ('0x75e41bc35ff1bf14d81d1d2f649c0084a0f974f9289c803ec9898eeec4c8d0b8', 'changed_master_copy', 'upgrade', 'arg0', ''),
            ('0x610f7ff2b304ae8903c3de74c60c6ab1f7d6226b3f52c5161905bb5ad4039c93', 'changed_threshold', 'admin', '', ''),
            ('0x1151116914515bc0891ff9047a6cb32cf902546f83066499bcf8ba33d2353fa2', 'changed_guard', 'admin', 'arg0', ''),
            ('0xecdf3a3effea5783a3c4c2140e677577666428d44ed9d474a0b3a4c9943f8440', 'enabled_module', 'admin', 'arg0', ''),
            ('0xaab4fa2b463f581b2b32cb3b7e3b704b9ce37cc209b5fb4d77e593ace4054276', 'disabled_module', 'admin', '', 'arg0'),
            ('0x2f8788117e7eff1d82e926ec794901d17c78024a50270940304540a733656f0d', 'role_granted', 'role', 'topic2', ''),
            ('0xf6391f5c32d9c69d2a47ea670b442974b53935d1edc7fd64eb21e047a839171b', 'role_revoked', 'role', '', 'topic2'),
            ('0xbd79b86ffe0ab8e8776151514217cd7cacd52c909f66475c3af44e129f0b00ff', 'role_admin_changed', 'role', '', ''),
            ('0x62e78cea01bee320cd4e420270b5ea74000d11b0c9f74754ebdbfc544b05a258', 'paused', 'pause', 'arg0', ''),
            ('0x5db9ee0a495bf2e6ff9c91a7834c1ba4fdd244a5e8aa4e537bd38aeae4b073aa', 'unpaused', 'pause', 'arg0', ''),
            ('0xc32e6d5d6d1de257f64eac19ddb1f700ba13527983849c9486b1ab007ea28381', 'paused', 'pause', '', ''),
            ('0xa45f47fdea8a1efdd9029a5691c7f759c32b7c698632b563573e155625d16933', 'unpaused', 'pause', '', ''),
            ('0x1163213dbd11d2d966db59d270ddfc3c6fbe0540ffe8f0e7f38c5cac16d2f36b', 'pause_extended', 'pause', 'arg0', ''),
            ('0x7f26b83ff96e1f2b6a682f133852f6798a09c465da95921460cefb3847402498', 'initialized', 'initialize', '', ''),
            ('0xc7f505b2f371ae2175ee4913f4499e1f2633a7b5936321eed1cdaeb6115181d2', 'initialized', 'initialize', '', ''),
            ('0x1d2b0bda21d56b8bd12d4f94ebacffdfb35f5e226f84b461103bb8beab6353be', 'config_update', 'config', '', ''),
            ('0x7b743789cff01dafdeae47739925425aab5dfd02d0c8229e4a508bcd2b9f42bb', 'config_update', 'config', '', ''),
            ('0xb876f6594132c89891d2fd198e925e999be741ec809abb58bfe9b966876cc06c', 'feature_set', 'config', '', ''),
            ('0x049fe9dd413cdf037cce27011cc1790c753118272f3630e6e8bdfa5e82081760', 'respected_game_type_set', 'config', '', ''),
            ('0xcee0703b5e4bad4efededab85c9fd1aec17dee7c5f6c584330e0509b677745a2', 'respected_game_type_set', 'config', '', ''),
            ('0x6e5b1ba771e8e484f741ed085f039ff4e5c6e882eaf68f550fb390922d0ae4a7', 'retirement_timestamp_set', 'config', '', ''),
            ('0x192c289026d59a41a27f5aea08f3969b57931b0589202d14f4368cded95d3cda', 'dispute_game_blacklisted', 'config', 'topic1', ''),
            ('0xf21c460f1a625f760228d02c2c395bdcb3f53993d6cfad70492ab8544b164e0c', 'proof_maturity_delay_seconds_set', 'config', '', ''),
            ('0xa47fcdf075d680d3817bfca7973b373e1a5f6cfc3b444748299cc2b83d8348f9', 'implementation_args_set', 'config', '', ''),
            ('0x74d6665c4b26d5596a5aa13d3014e0c06af4d322075a797f87b03cd4c5bc91ca', 'init_bond_updated', 'config', '', ''),
            ('0x9e5368471a58d81987e5dc7d6374dd5ed5e756cc95a79ff726903423bce0060d', 'portal_migrated', 'custody', 'data1', 'data0'),
            ('0xd893f630c6867fa43689da9ae949ebf04cac24aad3b45c759d442ed3c32e3a37', 'eth_migrated', 'custody', 'topic1', ''),
            ('0x87eb4064140fbec95a8de570e01b4c650c00ecd677560af9f298a975b636c22d', 'liquidity_migrated', 'custody', 'topic1', ''),
            ('0xb58278ed56aa79ad2e243963b44b165a8f76d629f61c01dd3649d658e0eacca4', 'liquidity_received', 'custody', 'topic1', ''),
            ('0x90a7fac2e56aebe4889351fb04eda5efb28b19dedf288bdbfd3cfd817c79630f', 'portal_authorized', 'custody', 'topic1', ''),
            ('0x5d2682e700a2146c8e2381e0b407003576a54e96dd08f40f3ea0d2b8706db106', 'lockbox_authorized', 'custody', 'topic1', '')
        )
    ),
    logs AS (
        SELECT
            block_number,
            any(transaction_index) AS transaction_index,
            transaction_hash,
            log_index,
            address,
            topic0,
            ifNull(any(topic1), '') AS topic1,
            ifNull(any(topic2), '') AS topic2,
            ifNull(any(topic3), '') AS topic3,
            ifNull(any(data), '') AS data
        FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }}
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND address GLOBAL IN (SELECT address FROM contracts)
            AND topic0 GLOBAL IN (SELECT topic0 FROM events)
        GROUP BY block_number, transaction_hash, log_index, address, topic0
    ),
    blocks AS (
        SELECT block_number, any(block_date_time) AS block_date_time
        FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }}
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
        GROUP BY block_number
    ),
    decoded AS (
        SELECT
            l.*,
            e.event_name AS event_name,
            e.change_type AS change_type,
            e.new_address_from AS new_address_from,
            e.previous_address_from AS previous_address_from,
            map(
                'topic1', concat('0x', substring(l.topic1, 27, 40)),
                'topic2', concat('0x', substring(l.topic2, 27, 40)),
                'topic3', concat('0x', substring(l.topic3, 27, 40)),
                'data0', concat('0x', substring(l.data, 27, 40)),
                'data1', concat('0x', substring(l.data, 91, 40)),
                'arg0', concat('0x', if(l.topic1 != '', substring(l.topic1, 27, 40), substring(l.data, 27, 40)))
            ) AS arguments
        FROM logs AS l
        GLOBAL INNER JOIN events AS e ON e.topic0 = l.topic0
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    d.block_number AS block_number,
    b.block_date_time AS block_date_time,
    toUInt32(d.transaction_index) AS transaction_index,
    d.transaction_hash AS transaction_hash,
    d.log_index AS log_index,
    c.chain AS chain,
    c.role AS role,
    d.address AS address,
    d.event_name AS event_name,
    d.change_type AS change_type,
    if(d.new_address_from = '', '', d.arguments[d.new_address_from]) AS new_address,
    if(d.previous_address_from = '', '', d.arguments[d.previous_address_from]) AS previous_address,
    d.topic0 AS topic0,
    d.topic1 AS topic1,
    d.topic2 AS topic2,
    d.topic3 AS topic3,
    d.data AS data
FROM decoded AS d
GLOBAL INNER JOIN contracts AS c ON c.address = d.address
GLOBAL INNER JOIN blocks AS b ON b.block_number = d.block_number
SETTINGS parallel_distributed_insert_select = 0
