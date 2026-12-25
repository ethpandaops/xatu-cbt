---
table: dim_bridge_contract
type: scheduled
schedule: "@every 1h"
tags:
  - execution
  - bridge
---
-- Bridge contracts on mainnet: one row per contract, role and block range, read
-- by the bridge models to name the chain of each contract. The block ranges come from each
-- contract's creation and from the blocks where custody or a role moved to a new
-- contract. A contract serving several chains is listed once, under its first
-- chain, with the others in shared_with. When a role moves to a new contract,
-- the block of the move belongs to the new one.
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
    ('op_mainnet', 'op_stack', 'portal', '0xbeb5fc579115071764c7423a4f12edde41f106ed', 17365802, 22990598, true, false, [], 'OptimismPortal'),
    ('op_mainnet', 'op_stack', 'portal', '0xbeb5fc579115071764c7423a4f12edde41f106ed', 22990599, NULL, false, false, [], 'OptimismPortal'),
    ('op_mainnet', 'op_stack', 'l1_standard_bridge', '0x99c9fc46f92e8a1c0dec1b1747d010903e884be1', 12686786, 17423158, true, true, [], 'L1StandardBridge'),
    ('op_mainnet', 'op_stack', 'l1_standard_bridge', '0x99c9fc46f92e8a1c0dec1b1747d010903e884be1', 17423159, NULL, false, true, [], 'L1StandardBridge'),
    ('op_mainnet', 'op_stack', 'l1_cross_domain_messenger', '0x25ace71c97b33cc4729cf772ae268934f7ab5fa1', 12686757, NULL, false, false, [], 'L1CrossDomainMessenger'),
    ('op_mainnet', 'op_stack', 'eth_lockbox', '0x322b47ff1fa8d5611f761e3e275c45b71b294d43', 22990599, 26629192, true, false, [], 'ETHLockbox'),
    ('op_mainnet', 'op_stack', 'eth_lockbox', '0x28cac9a54b762422239bac2698ce7afc72280624', 26629193, NULL, true, false, ['unichain'], 'ETHLockbox (shared)'),
    ('op_mainnet', 'op_stack', 'l2_output_oracle', '0xdfe97868233d1aa22e815a266982f2cf17685a27', 17365801, 20062695, false, false, [], 'L2OutputOracle'),
    ('op_mainnet', 'op_stack', 'dispute_game_factory', '0xe5965ab5962edc7477c8520243a95517cd252fa9', 20062696, 26629192, false, false, [], 'DisputeGameFactory'),
    ('op_mainnet', 'op_stack', 'dispute_game_factory', '0xeab7de19b50083c1a7b95e01ff19ace614c83536', 26629193, NULL, false, false, ['unichain'], 'DisputeGameFactory (shared)'),
    ('op_mainnet', 'op_stack', 'anchor_state_registry', '0x23b2c62946350f4246f9f9d027e071f0264fd113', 22990599, 26629192, false, false, [], 'AnchorStateRegistry'),
    ('op_mainnet', 'op_stack', 'anchor_state_registry', '0xc004d3d0ead9d2f9cdf4f59704c869aca139b52e', 26629193, NULL, false, false, ['unichain'], 'AnchorStateRegistry (shared)'),
    ('op_mainnet', 'op_stack', 'system_config', '0x229047fed2591dbec1ef1118d64f7af3db9eb290', 17365804, NULL, false, false, [], 'SystemConfig'),
    ('op_mainnet', 'op_stack', 'token_escrow', '0x467194771dae2967aef3ecbedd3bf9a310c76c65', 12781427, NULL, false, true, [], 'DAI L1Escrow'),
    ('op_mainnet', 'op_stack', 'token_escrow', '0x5fd79d46eba7f351fe49bff9e87cdea6c821ef9f', 12409015, NULL, false, true, [], 'SynthetixBridgeEscrow'),
    ('op_mainnet', 'op_stack', 'token_bridge', '0x76943c0d61395d8f2edf9060e1533529cae05de6', 15281202, NULL, false, true, [], 'Lido wstETH L1ERC20TokenBridge'),
    -- Unichain. Its own lockbox and factory served it until the 14 Dec 2026
    -- migration onto the contracts it shares with OP Mainnet.
    ('unichain', 'op_stack', 'portal', '0x0bd48f6b86a26d3a217d0fa6ffe2b491b956a7a2', 21116350, 22990721, true, false, [], 'OptimismPortal'),
    ('unichain', 'op_stack', 'portal', '0x0bd48f6b86a26d3a217d0fa6ffe2b491b956a7a2', 22990722, NULL, false, false, [], 'OptimismPortal'),
    ('unichain', 'op_stack', 'l1_standard_bridge', '0x81014f44b0a345033bb2b3b21c7a1a308b35feea', 21116352, NULL, false, true, [], 'L1StandardBridge'),
    ('unichain', 'op_stack', 'l1_cross_domain_messenger', '0x9a3d64e386c18cb1d6d5179a9596a4b5736e98a6', 21116353, NULL, false, false, [], 'L1CrossDomainMessenger'),
    ('unichain', 'op_stack', 'eth_lockbox', '0x08ba0023ed60c7bd040716dd13c45fa0062df5c5', 22990722, 26629192, true, false, [], 'ETHLockbox'),
    ('unichain', 'op_stack', 'dispute_game_factory', '0x2f12d621a16e2d3285929c9996f478508951dfe4', 21116356, 26629192, false, false, [], 'DisputeGameFactory'),
    ('unichain', 'op_stack', 'anchor_state_registry', '0x27cf508e4e3aa8d30b3226ac3b5ea0e8bcacaff9', 22990722, 26629192, false, false, [], 'AnchorStateRegistry'),
    ('unichain', 'op_stack', 'system_config', '0xc407398d063f942febbcc6f80a156b47f3f1bda6', 21116351, NULL, false, false, [], 'SystemConfig'),
    -- Base. The portal holds its ETH, and it has no lockbox.
    ('base', 'op_stack', 'portal', '0x49048044d57e1c92a77f79988d21fa8faf74e97e', 17482143, NULL, true, false, [], 'OptimismPortal'),
    ('base', 'op_stack', 'l1_standard_bridge', '0x3154cf16ccdb4c6d922629664174b904d80f2c35', 17482143, NULL, false, true, [], 'L1StandardBridge'),
    ('base', 'op_stack', 'l1_cross_domain_messenger', '0x866e82a600a1414e583f7f13623f1ac5d58b0afa', 17482143, NULL, false, false, [], 'L1CrossDomainMessenger'),
    ('base', 'op_stack', 'l2_output_oracle', '0x56315b90c40730925ec5485cf004d835058518a0', 17482143, 21079408, false, false, [], 'L2OutputOracle'),
    ('base', 'op_stack', 'dispute_game_factory', '0x43edb88c4b80fdd2adff2412a7bebf9df42cb40e', 21079409, NULL, false, false, [], 'DisputeGameFactory'),
    ('base', 'op_stack', 'anchor_state_registry', '0x909f6cf47ed12f010a796527f562bfc26c7f4e72', 23527741, NULL, false, false, [], 'AnchorStateRegistry'),
    ('base', 'op_stack', 'system_config', '0x73a79fab69143498ed3712e519a88a918e1f4072', 17482143, NULL, false, false, [], 'SystemConfig'),
    ('base', 'op_stack', 'token_bridge', '0x9de443adc5a411e83f1878ef24c3f52c61571e72', 18236815, NULL, false, true, [], 'Lido wstETH L1ERC20TokenBridge'),
    -- Arbitrum One. ETH moved from the Classic bridge to the Nitro bridge at the
    -- Nitro migration, and the rollup contract changed at BoLD.
    ('arbitrum_one', 'arbitrum', 'bridge', '0x011b6e24ffb0b5f5fcc564cf4183c5bbbc96d515', 12525700, 15447564, true, false, [], 'Bridge (Classic)'),
    ('arbitrum_one', 'arbitrum', 'bridge', '0x8315177ab297ba92a06054ce80a67ed4dbd7ed3a', 15411056, NULL, true, false, [], 'Bridge'),
    ('arbitrum_one', 'arbitrum', 'inbox', '0x4dbd4fc535ac27206064b68ffcf827b0a60bab3f', 12525700, NULL, false, false, [], 'Inbox'),
    ('arbitrum_one', 'arbitrum', 'sequencer_inbox', '0x1c479675ad559dc151f6ec7ed3fbf8cee79582b6', 15411056, NULL, false, false, [], 'SequencerInbox'),
    ('arbitrum_one', 'arbitrum', 'outbox', '0x0b9857ae2d4a3dbe74ffe1d7df045bb7f96e4840', 15411056, NULL, false, false, [], 'Outbox'),
    -- The Nitro bridge still pays withdrawals proven through the Classic outboxes.
    ('arbitrum_one', 'arbitrum', 'outbox', '0x667e23abd27e623c11d4cc00ca3ec4d0bd63337a', 12642748, NULL, false, false, [], 'Outbox (Classic, first)'),
    ('arbitrum_one', 'arbitrum', 'outbox', '0x760723cd2e632826c38fef8cd438a4cc7e7e1a40', 13131408, NULL, false, false, [], 'Outbox (Classic)'),
    ('arbitrum_one', 'arbitrum', 'rollup', '0x5ef0d09d1e6204141b4d37530808ed19f60fba35', 15411056, 21830859, false, false, [], 'Rollup'),
    ('arbitrum_one', 'arbitrum', 'rollup', '0x4dceb440657f21083db8add07665f8ddbe1dcfc0', 21830860, NULL, false, false, [], 'Rollup (BoLD)'),
    ('arbitrum_one', 'arbitrum', 'rollup_event_inbox', '0x57bd336d579a51938619271a7cc137a46d0501b1', 15411056, NULL, false, false, [], 'RollupEventInbox'),
    ('arbitrum_one', 'arbitrum', 'challenge_manager', '0xa5565d266c3c3ee90b16be8a5b13d587ef559fb0', 21830860, NULL, false, false, [], 'EdgeChallengeManager (BoLD)'),
    ('arbitrum_one', 'arbitrum', 'upgrade_executor', '0x3fffbadaf827559da092217e474760e2b2c3cedd', 16840309, NULL, false, false, [], 'UpgradeExecutor'),
    ('arbitrum_one', 'arbitrum', 'proxy_admin', '0x554723262467f125ac9e1cdfa9ce15cc53822dbd', 15411056, NULL, false, false, [], 'ProxyAdmin'),
    ('arbitrum_one', 'arbitrum', 'gateway_router', '0x72ce9c846789fdb6fc1f34ac4ad25dd9ef7031ef', 12640865, NULL, false, false, [], 'L1GatewayRouter'),
    ('arbitrum_one', 'arbitrum', 'erc20_gateway', '0xa3a7b6f88361f48403514059f1f16c8e78d60eec', 12640867, NULL, false, true, [], 'L1ERC20Gateway'),
    ('arbitrum_one', 'arbitrum', 'custom_gateway', '0xcee284f754e854890e311e3280b767f80797180d', 12647126, NULL, false, true, [], 'L1CustomGateway'),
    -- Unwraps WETH and forwards the ETH into the bridge, so it holds nothing.
    ('arbitrum_one', 'arbitrum', 'weth_gateway', '0xd92023e9d9911199a6711321d1277285e6d4e2db', 12725751, NULL, false, false, [], 'L1WethGateway'),
    -- Other gateways depositing into the bridge, found from their deposits.
    -- Their custody is not checked yet.
    ('arbitrum_one', 'arbitrum', 'token_gateway', '0xd3b5b60020504bc3489d6949d545893982ba3011', 13262298, NULL, false, false, [], 'DAI gateway'),
    ('arbitrum_one', 'arbitrum', 'token_gateway', '0x6142f1c8bbf02e6a6bd074e8d564c9a5420a0676', 14207255, NULL, false, false, [], 'Livepeer gateway'),
    ('arbitrum_one', 'arbitrum', 'token_gateway', '0x797758746c150cdcaac38d294319322d2b753d4a', 14264671, NULL, false, false, [], 'Token gateway'),
    ('arbitrum_one', 'arbitrum', 'token_gateway', '0x0f25c1dc2a9922304f2eac71dca9b07e310e8e5a', 15497052, NULL, false, true, [], 'Lido wstETH gateway'),
    ('arbitrum_one', 'arbitrum', 'token_gateway', '0x01cdc91b0a9ba741903aa3699bf4ce31d6c5cc06', 16098445, NULL, false, false, [], 'Token gateway'),
    ('arbitrum_one', 'arbitrum', 'token_gateway', '0xbbce8aa77782f13d4202a230d978f361b011db27', 16840312, NULL, false, false, [], 'Token gateway'),
    ('arbitrum_one', 'arbitrum', 'token_gateway', '0x84b9700e28b23f873b82c1beb23d86c091b6079e', 21916640, NULL, false, false, [], 'Token gateway'),
    -- Robinhood Chain, an Arbitrum chain that settles on Ethereum, deployed by the
    -- RollupCreator at block 24994238 and its token bridge one block later. The WETH
    -- gateway unwraps deposits, so their ETH sits in the bridge, not the gateway.
    ('robinhood_chain', 'arbitrum', 'bridge', '0xdf8755334ce7a73ccf6b581c02ea649ae3e864b3', 24994238, NULL, true, false, [], 'Bridge'),
    ('robinhood_chain', 'arbitrum', 'inbox', '0x1a07cc4bd17e0118bdb54d70990d2158abad7a2d', 24994238, NULL, false, false, [], 'Inbox'),
    ('robinhood_chain', 'arbitrum', 'sequencer_inbox', '0xbd0d173eeb87d57a09521c24388a12789f33ba96', 24994238, NULL, false, false, [], 'SequencerInbox'),
    ('robinhood_chain', 'arbitrum', 'rollup_event_inbox', '0xc34f4907822d1cdc6ae3038be22e6f12dea35bd4', 24994238, NULL, false, false, [], 'RollupEventInbox'),
    ('robinhood_chain', 'arbitrum', 'outbox', '0xf0ce991ea4a0d2400a4ab49b20ae333f6dce3de9', 24994238, NULL, false, false, [], 'Outbox'),
    ('robinhood_chain', 'arbitrum', 'rollup', '0x23a19d23e89166adedbdcb432518ab01e4272d94', 24994238, NULL, false, false, [], 'Rollup (BoLD)'),
    ('robinhood_chain', 'arbitrum', 'challenge_manager', '0x6f38fc91105fc9a43931dca33450ab3315e3d4fa', 24994238, NULL, false, false, [], 'EdgeChallengeManager'),
    ('robinhood_chain', 'arbitrum', 'upgrade_executor', '0x552603b4bc1f5e896af2854548d6380f45f1b4bf', 24994238, NULL, false, false, [], 'UpgradeExecutor'),
    ('robinhood_chain', 'arbitrum', 'proxy_admin', '0x1232813bdd40aa9d53066a880de78a4be70b90fd', 24994238, NULL, false, false, [], 'ProxyAdmin'),
    ('robinhood_chain', 'arbitrum', 'gateway_router', '0x6a2e3a1e16fc29f27ce61429746d558d656975bb', 24994239, NULL, false, false, [], 'L1GatewayRouter'),
    ('robinhood_chain', 'arbitrum', 'erc20_gateway', '0x85001cc4867c5e1c22da4b79bb8852b9e2a06da0', 24994239, NULL, false, true, [], 'L1ERC20Gateway'),
    ('robinhood_chain', 'arbitrum', 'custom_gateway', '0x9368eaebfe6e063c69dcf8126711a6997e0ecee1', 24994239, NULL, false, true, [], 'L1CustomGateway'),
    ('robinhood_chain', 'arbitrum', 'weth_gateway', '0xf7e12b9614b509c747ab4423bc4acf923759cf1b', 24994239, NULL, false, false, [], 'L1WethGateway'),
    -- Contracts that upgrade, own or pause the ones above. OP Mainnet, Unichain and,
    -- until it moved to its own on 3 Mar 2026, Base pause through one SuperchainConfig.
    ('op_mainnet', 'op_stack', 'proxy_admin', '0x543ba4aadbab8f9025686bd03993043599c6fb04', 17365800, NULL, false, false, [], 'ProxyAdmin'),
    ('op_mainnet', 'op_stack', 'proxy_admin_owner', '0x5a0aae59d09fccbddb6c6cceb07b7279367c3d2a', 19193284, 25976343, false, false, [], 'ProxyAdmin owner Safe'),
    ('op_mainnet', 'op_stack', 'proxy_admin_owner', '0x5a0aae59d09fccbddb6c6cceb07b7279367c3d2a', 25976344, NULL, false, false, ['unichain'], 'ProxyAdmin owner Safe'),
    ('op_mainnet', 'op_stack', 'address_manager', '0xde1fcfb0851916ca5101820a69b13a4e276bd81f', 12686687, NULL, false, false, [], 'AddressManager'),
    ('op_mainnet', 'op_stack', 'superchain_config', '0x95703e0982140d16f8eba6d158fccede42f04a4c', 19064589, 24578432, false, false, ['unichain', 'base'], 'SuperchainConfig'),
    ('op_mainnet', 'op_stack', 'superchain_config', '0x95703e0982140d16f8eba6d158fccede42f04a4c', 24578433, NULL, false, false, ['unichain'], 'SuperchainConfig'),
    ('unichain', 'op_stack', 'proxy_admin', '0x3b73fa8d82f511a3cae17b5a26e4e1a2d5e2f2a4', 21116348, NULL, false, false, [], 'ProxyAdmin'),
    ('unichain', 'op_stack', 'address_manager', '0x8098f676033a377b9defe302e9fe6877cd63d575', 21116347, NULL, false, false, [], 'AddressManager'),
    ('base', 'op_stack', 'proxy_admin', '0x0475cbcaebd9ce8afa5025828d5b98dfb67e059e', 17482143, NULL, false, false, [], 'ProxyAdmin'),
    ('base', 'op_stack', 'proxy_admin_owner', '0x7bb41c3008b3f03fe483b28b8db90e19cf07595c', 17872326, NULL, false, false, [], 'ProxyAdmin owner Safe'),
    ('base', 'op_stack', 'address_manager', '0x8efb6b5c4767b09dc9aa6af4eaa89f749522bae2', 17482143, NULL, false, false, [], 'AddressManager'),
    ('base', 'op_stack', 'superchain_config', '0xb535ff7f118260a952ce65e7ff41b1743de8ee6c', 24578433, NULL, false, false, [], 'SuperchainConfig'),
    -- Lighter. The rollup contract holds every asset, and took ETH once ETH became an
    -- asset. Batch proofs go to the verifier proxy, whose implementation upgrades replace.
    ('lighter', 'lighter', 'rollup', '0x3b4d794a66304f130a4db8f2551b0070dfcf5ca7', 21642011, 23939551, false, true, [], 'ZkLighter'),
    ('lighter', 'lighter', 'rollup', '0x3b4d794a66304f130a4db8f2551b0070dfcf5ca7', 23939552, NULL, true, true, [], 'ZkLighter'),
    ('lighter', 'lighter', 'verifier', '0xac3ce44b6ff4e402858c99d5699ff63131572baa', 21642011, NULL, false, false, [], 'ZkLighterVerifier'),
    ('lighter', 'lighter', 'governance', '0xa464da0b43f80ee3ffc4795cbbfc78472b5c81a1', 21642011, NULL, false, false, [], 'Governance'),
    ('lighter', 'lighter', 'upgrade_gatekeeper', '0x94da8a995d0d82ef0fe7e509c6d76c22603b6f67', 21642011, NULL, false, false, [], 'UpgradeGatekeeper'),
    -- Validity rollups, and the routers and gateways their proof checks go through.
    -- Each router or gateway picks the verifier for a proof, and the verifiers behind
    -- them are replaced often (Linea's about monthly), so they are not listed here.
    -- Custody of these rollups is not checked yet.
    ('zksync_era', 'zk_stack', 'rollup', '0x32400084c286cf3e17e7b677ea9583e60a000324', 16621828, NULL, false, false, [], 'Diamond proxy'),
    ('zk_stack', 'zk_stack', 'verifier', '0x5d5d33b16d9e79d9d9b8196ec760e70a31a44711', 26129571, NULL, false, false, ['zksync_era'], 'DualVerifier (router)'),
    ('linea', 'linea', 'rollup', '0xd19d4b5d358258f05d7b411e21a1460d11b0876f', 17677070, NULL, false, false, [], 'LineaRollup'),
    ('scroll', 'scroll', 'rollup', '0xa13baf47339d63b743e7da8741db5456dac1e556', 18306934, NULL, false, false, [], 'ScrollChain'),
    ('scroll', 'scroll', 'verifier', '0x4cea3e866e7c57fd75cb0ca3e9f5f1151d4ead3f', 20460107, NULL, false, false, [], 'MultipleVersionRollupVerifier (router)'),
    -- Mantle is an OP Stack chain with its own proof contracts, so its protocol is not op_stack,
    -- and the op_stack withdrawal models leave it out.
    ('mantle', 'mantle', 'l2_output_oracle', '0x31d543e7be1da6efdc2206ef7822879045b9f481', 19434935, NULL, false, false, [], 'OPSuccinctL2OutputOracle'),
    ('mantle', 'mantle', 'portal', '0xc54cb22944f2be476e02decfcd7e3e7d3e15a8fb', 19434938, NULL, false, false, [], 'OptimismPortal'),
    ('derive', 'derive', 'rollup', '0xd330145c17fb6ef2a21acf1275ce683a305f58bb', 26097583, NULL, false, false, [], 'VerifiableApp'),
    ('taiko', 'taiko', 'rollup', '0x6f21c543a4af5189ebdb0723827577e1ef57ef1f', 24585332, NULL, false, false, [], 'MainnetInbox'),
    ('katana', 'agglayer', 'rollup', '0x100d3ca4f97776a40a7d93db4abf0fea34230666', 22431675, NULL, false, false, [], 'AggchainFEP'),
    ('adi', 'zk_stack', 'rollup', '0x0583ef2b6416cb7b287406438b940e4d99680c5b', 23874898, NULL, false, false, [], 'Diamond proxy'),
    ('starknet', 'starknet', 'rollup', '0xc662c410c0ecf747543f5ba90660f6abebd9c8c4', 13620297, NULL, false, false, [], 'Starknet core'),
    ('agglayer', 'agglayer', 'rollup_manager', '0x5132a183e9f3cb7c848b0aac5ae0c4f0491b7ab2', 16896721, NULL, false, false, [], 'PolygonRollupManager'),
    ('agglayer', 'agglayer', 'verifier', '0x046bb8bb98db4cecbb2929542686b74b516274b3', 22717971, NULL, false, false, [], 'SP1 verifier route (proxy)'),
    ('sp1', 'sp1', 'verifier', '0x3b6041173b80e77f038f3f2c0f9744f04837185e', 20233410, NULL, false, false, [], 'SP1VerifierGateway (PLONK)'),
    -- LayerZero v2. The endpoint registered its message libraries in these
    -- blocks. USDT0's OFTAdapter and the Stargate pools hold what they lock, ETH
    -- in the native pool and a token in the others. The pools send through the
    -- shared TokenMessaging app and also emit OFT events with no packet in the
    -- transaction, for bus rides and retries.
    ('layerzero', 'layerzero_v2', 'endpoint', '0x1a44076050125825900e736c501f859c50fe728c', 19093715, NULL, false, false, [], 'EndpointV2'),
    ('layerzero', 'layerzero_v2', 'send_library', '0xbb2ea70c9e858123480642cf96acbcce1372dce1', 19094111, NULL, false, false, [], 'SendUln302'),
    ('layerzero', 'layerzero_v2', 'receive_library', '0xc02ab410f0734efa3f14628780e6e695156024c2', 19094111, NULL, false, false, [], 'ReceiveUln302'),
    ('layerzero', 'layerzero_v2', 'read_library', '0x74f55bc2a79a27a0bf1d1a35db5d0fc36b9fdb9d', 21096360, NULL, false, false, [], 'ReadLib1002'),
    ('layerzero', 'layerzero_v2', 'oft_adapter', '0x6c96de32cea08842dcc4058c14d3aaad7fa41dee', 21580781, NULL, false, true, [], 'USDT0 OFTAdapter'),
    ('layerzero', 'stargate_v2', 'token_messaging', '0x6d6620efa72948c5f68a3c8646d58c00d3f4a980', 19963232, NULL, false, false, [], 'Stargate TokenMessaging'),
    ('layerzero', 'stargate_v2', 'stargate_pool', '0x77b2043768d28e9c9ab44e1abfc95944bce57931', 19963227, NULL, true, false, [], 'StargatePoolNative (ETH)'),
    ('layerzero', 'stargate_v2', 'stargate_pool', '0x268ca24daeff1fac2ed883c598200ccbb79e931d', 19963228, NULL, false, true, [], 'StargatePool (mETH)'),
    ('layerzero', 'stargate_v2', 'stargate_pool', '0xcdafb1b2db43f366e48e6f614b8dccbfeefeecd3', 19963229, NULL, false, true, [], 'StargatePool (METIS)'),
    ('layerzero', 'stargate_v2', 'stargate_pool', '0xc026395860db2d07ee33e05fe50ed7bd583189c7', 19963230, NULL, false, true, [], 'StargatePool (USDC)'),
    ('layerzero', 'stargate_v2', 'stargate_pool', '0x933597a323eb81cae705c5bc29985172fd5a3973', 19963231, NULL, false, true, [], 'StargatePool (USDT)'),
    ('layerzero', 'stargate_v2', 'stargate_pool', '0x783129e4d7ba0af0c896c239e57c06df379aae8c', 23229076, NULL, false, true, [], 'StargatePool (EURC)')
)
WHERE '{{ .env.NETWORK }}' = 'mainnet';

DELETE FROM
  `{{ .self.database }}`.`{{ .self.table }}{{ if .clickhouse.cluster }}{{ .clickhouse.local_suffix }}{{ end }}`
{{ if .clickhouse.cluster }}
  ON CLUSTER '{{ .clickhouse.cluster }}'
{{ end }}
WHERE updated_date_time < fromUnixTimestamp({{ .task.start }})
{{ if .clickhouse.cluster }}
SETTINGS lightweight_deletes_sync = 0
{{ end }};
