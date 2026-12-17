---
table: dim_bridge_contract
type: scheduled
schedule: "@every 1h"
tags:
  - execution
  - bridge
---
-- Bridge contracts on mainnet: one row per contract, role and block range, read
-- by the bridge models to find their contracts. The block ranges come from each
-- contract's creation and from the blocks where custody or a role moved to a new
-- contract. A contract serving several chains is listed once, under its first
-- chain, with the others in shared_with.
--
-- Rows are only ever added or corrected here. Models that already processed
-- blocks for a contract added later need those blocks reprocessed.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    chain,
    protocol,
    role,
    address,
    start_block,
    end_block,
    holds_eth,
    holds_tokens,
    shared_with,
    label
FROM values(
    'chain String, protocol String, role String, address String, start_block UInt32, end_block Nullable(UInt32), holds_eth Bool, holds_tokens Bool, shared_with Array(String), label String',
    -- OP Mainnet. ETH moved from the L1StandardBridge to the portal at Bedrock, to
    -- the OP ETHLockbox in July 2025, and to the lockbox shared with Unichain on
    -- 14 Dec 2026, which also brought the shared dispute game factory.
    ('op_mainnet', 'op_stack', 'portal', '0xbeb5fc579115071764c7423a4f12edde41f106ed', 17365802, 22990599, true, false, [], 'OptimismPortal'),
    ('op_mainnet', 'op_stack', 'portal', '0xbeb5fc579115071764c7423a4f12edde41f106ed', 22990600, NULL, false, false, [], 'OptimismPortal'),
    ('op_mainnet', 'op_stack', 'l1_standard_bridge', '0x99c9fc46f92e8a1c0dec1b1747d010903e884be1', 12686786, 17423158, true, true, [], 'L1StandardBridge'),
    ('op_mainnet', 'op_stack', 'l1_standard_bridge', '0x99c9fc46f92e8a1c0dec1b1747d010903e884be1', 17423159, NULL, false, true, [], 'L1StandardBridge'),
    ('op_mainnet', 'op_stack', 'l1_cross_domain_messenger', '0x25ace71c97b33cc4729cf772ae268934f7ab5fa1', 12686757, NULL, false, false, [], 'L1CrossDomainMessenger'),
    ('op_mainnet', 'op_stack', 'eth_lockbox', '0x322b47ff1fa8d5611f761e3e275c45b71b294d43', 22990599, 26629193, true, false, [], 'ETHLockbox'),
    ('op_mainnet', 'op_stack', 'eth_lockbox', '0x28cac9a54b762422239bac2698ce7afc72280624', 26629193, NULL, true, false, ['unichain'], 'ETHLockbox (shared)'),
    ('op_mainnet', 'op_stack', 'l2_output_oracle', '0xdfe97868233d1aa22e815a266982f2cf17685a27', 17365801, 20062434, false, false, [], 'L2OutputOracle'),
    ('op_mainnet', 'op_stack', 'dispute_game_factory', '0xe5965ab5962edc7477c8520243a95517cd252fa9', 19884569, 26629193, false, false, [], 'DisputeGameFactory'),
    ('op_mainnet', 'op_stack', 'dispute_game_factory', '0xeab7de19b50083c1a7b95e01ff19ace614c83536', 26629193, NULL, false, false, ['unichain'], 'DisputeGameFactory (shared)'),
    ('op_mainnet', 'op_stack', 'anchor_state_registry', '0x23b2c62946350f4246f9f9d027e071f0264fd113', 22990599, 26629193, false, false, [], 'AnchorStateRegistry'),
    ('op_mainnet', 'op_stack', 'anchor_state_registry', '0xc004d3d0ead9d2f9cdf4f59704c869aca139b52e', 26629193, NULL, false, false, ['unichain'], 'AnchorStateRegistry (shared)'),
    ('op_mainnet', 'op_stack', 'system_config', '0x229047fed2591dbec1ef1118d64f7af3db9eb290', 17365804, NULL, false, false, [], 'SystemConfig'),
    -- Unichain. Its own lockbox and factory served it until the 14 Dec 2026
    -- migration onto the contracts it shares with OP Mainnet.
    ('unichain', 'op_stack', 'portal', '0x0bd48f6b86a26d3a217d0fa6ffe2b491b956a7a2', 21116350, 22990722, true, false, [], 'OptimismPortal'),
    ('unichain', 'op_stack', 'portal', '0x0bd48f6b86a26d3a217d0fa6ffe2b491b956a7a2', 22990723, NULL, false, false, [], 'OptimismPortal'),
    ('unichain', 'op_stack', 'l1_standard_bridge', '0x81014f44b0a345033bb2b3b21c7a1a308b35feea', 21116352, NULL, false, true, [], 'L1StandardBridge'),
    ('unichain', 'op_stack', 'l1_cross_domain_messenger', '0x9a3d64e386c18cb1d6d5179a9596a4b5736e98a6', 21116353, NULL, false, false, [], 'L1CrossDomainMessenger'),
    ('unichain', 'op_stack', 'eth_lockbox', '0x08ba0023ed60c7bd040716dd13c45fa0062df5c5', 22990722, 26629193, true, false, [], 'ETHLockbox'),
    ('unichain', 'op_stack', 'dispute_game_factory', '0x2f12d621a16e2d3285929c9996f478508951dfe4', 21116356, 26629193, false, false, [], 'DisputeGameFactory'),
    ('unichain', 'op_stack', 'anchor_state_registry', '0x27cf508e4e3aa8d30b3226ac3b5ea0e8bcacaff9', 22990722, 26629193, false, false, [], 'AnchorStateRegistry'),
    ('unichain', 'op_stack', 'system_config', '0xc407398d063f942febbcc6f80a156b47f3f1bda6', 21116351, NULL, false, false, [], 'SystemConfig'),
    -- Base. The portal holds its ETH, and it has no lockbox.
    ('base', 'op_stack', 'portal', '0x49048044d57e1c92a77f79988d21fa8faf74e97e', 17482143, NULL, true, false, [], 'OptimismPortal'),
    ('base', 'op_stack', 'l1_standard_bridge', '0x3154cf16ccdb4c6d922629664174b904d80f2c35', 17482143, NULL, false, true, [], 'L1StandardBridge'),
    ('base', 'op_stack', 'l1_cross_domain_messenger', '0x866e82a600a1414e583f7f13623f1ac5d58b0afa', 17482143, NULL, false, false, [], 'L1CrossDomainMessenger'),
    ('base', 'op_stack', 'l2_output_oracle', '0x56315b90c40730925ec5485cf004d835058518a0', 17482143, 21079476, false, false, [], 'L2OutputOracle'),
    ('base', 'op_stack', 'dispute_game_factory', '0x43edb88c4b80fdd2adff2412a7bebf9df42cb40e', 20914005, NULL, false, false, [], 'DisputeGameFactory'),
    ('base', 'op_stack', 'anchor_state_registry', '0x909f6cf47ed12f010a796527f562bfc26c7f4e72', 23527741, NULL, false, false, [], 'AnchorStateRegistry'),
    ('base', 'op_stack', 'system_config', '0x73a79fab69143498ed3712e519a88a918e1f4072', 17482143, NULL, false, false, [], 'SystemConfig'),
    -- Arbitrum One. ETH moved from the Classic bridge to the Nitro bridge at the
    -- Nitro migration, and the rollup contract changed at BoLD.
    ('arbitrum_one', 'arbitrum', 'bridge', '0x011b6e24ffb0b5f5fcc564cf4183c5bbbc96d515', 12525700, 15447564, true, false, [], 'Bridge (Classic)'),
    ('arbitrum_one', 'arbitrum', 'bridge', '0x8315177ab297ba92a06054ce80a67ed4dbd7ed3a', 15411056, NULL, true, false, [], 'Bridge'),
    ('arbitrum_one', 'arbitrum', 'inbox', '0x4dbd4fc535ac27206064b68ffcf827b0a60bab3f', 12525700, NULL, false, false, [], 'Inbox'),
    ('arbitrum_one', 'arbitrum', 'sequencer_inbox', '0x1c479675ad559dc151f6ec7ed3fbf8cee79582b6', 15411056, NULL, false, false, [], 'SequencerInbox'),
    ('arbitrum_one', 'arbitrum', 'outbox', '0x0b9857ae2d4a3dbe74ffe1d7df045bb7f96e4840', 15411056, NULL, false, false, [], 'Outbox'),
    ('arbitrum_one', 'arbitrum', 'rollup', '0x5ef0d09d1e6204141b4d37530808ed19f60fba35', 15411056, 21830860, false, false, [], 'Rollup'),
    ('arbitrum_one', 'arbitrum', 'rollup', '0x4dceb440657f21083db8add07665f8ddbe1dcfc0', 21830860, NULL, false, false, [], 'Rollup (BoLD)'),
    ('arbitrum_one', 'arbitrum', 'gateway_router', '0x72ce9c846789fdb6fc1f34ac4ad25dd9ef7031ef', 12640865, NULL, false, false, [], 'L1GatewayRouter'),
    ('arbitrum_one', 'arbitrum', 'erc20_gateway', '0xa3a7b6f88361f48403514059f1f16c8e78d60eec', 12640867, NULL, false, true, [], 'L1ERC20Gateway'),
    ('arbitrum_one', 'arbitrum', 'custom_gateway', '0xcee284f754e854890e311e3280b767f80797180d', 12647126, NULL, false, true, [], 'L1CustomGateway')
)
WHERE '{{ .env.NETWORK }}' = 'mainnet'
