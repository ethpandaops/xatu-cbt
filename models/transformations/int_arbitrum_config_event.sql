---
table: int_arbitrum_config_event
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
-- Governance and permission changes on every Arbitrum contract in
-- dim_bridge_contract, from the events nitro-contracts and the token bridge emit:
--   Bridge          InboxToggle, OutboxToggle, SequencerInboxUpdated, RollupUpdated
--   Inbox           AllowListEnabledUpdated, AllowListAddressSet, PauseToggled and
--                   RewriteToggled (Classic)
--   SequencerInbox  BatchPosterSet, SequencerSet, BatchPosterManagerSet,
--                   MaxTimeVariationSet, BufferConfigSet, SetValidKeyset, InvalidateKeyset
--   Rollup          ValidatorsSet, ValidatorWhitelistDisabledSet, BaseStakeSet,
--                   ConfirmPeriodBlocksSet, MinimumAssertionPeriodSet, ValidatorAfkBlocksSet,
--                   WasmModuleRootSet, LoserStakeEscrowSet, AnyTrustFastConfirmerSet,
--                   ChallengeManagerSet, OutboxSet, OldOutboxRemoved, DelayedInboxSet,
--                   InboxSet, SequencerInboxSet, AssertionForceCreated,
--                   AssertionForceConfirmed, StakersForceRefunded,
--                   UserStakeUpdated (BoLD and earlier), UpgradedSecondary, RollupInitialized
--   Gateways        GatewaySet, DefaultGatewayUpdated, WhitelistSourceUpdated, TokenSet
--   Admin           TargetCallExecuted, UpgradeExecuted, OwnerFunctionCalled
-- Ownership, admin, role and pause events, which every bridge's contracts emit
-- alike, are in int_bridge_contract_change, and proxy upgrades in
-- int_bridge_contract_implementation.
--
-- ValidatorsSet(address[] validators, bool[] enabled) and StakersForceRefunded(address[])
-- get one row per address, numbered by item_index. Undecoded fields stay in data.
--
-- The contracts emit nothing for the settings initialize() writes, and the rollup's
-- removeWhitelistAfterValidatorAfk and removeWhitelistAfterFork turn the validator
-- whitelist off without an event. Rollups before BoLD and the SequencerInbox report
-- most setters only as OwnerFunctionCalled(id), whose ids differ per contract.
--
-- dim_bridge_contract is scheduled, so it gives this model no bounds. Until its
-- first run has loaded the Arbitrum contracts, this first statement fails the
-- interval, and CBT retries it instead of recording it with no rows. The registry
-- only lists mainnet contracts, so other networks run with no rows.
SELECT throwIf(
    (
        SELECT count()
        FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
        WHERE protocol = 'arbitrum'
    ) = 0
    AND '{{ .env.NETWORK }}' = 'mainnet',
    'dim_bridge_contract has no Arbitrum contracts yet'
);

INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    map(
        '0x6675ce8882cb71637de5903a193d218cc0544be9c0650cb83e0955f6aa2bf521', 'inbox_toggle',
        '0x49477e7356dbcb654ab85d7534b50126772d938130d1350e23e2540370c8dffa', 'outbox_toggle',
        '0x8c1e6003ed33ca6748d4ad3dd4ecc949065c89dceb31fdf546a5289202763c6a', 'sequencer_inbox_updated',
        '0xae1f5aa15f6ff844896347ceca2a3c24c8d3a27785efdeacd581a0a95172784a', 'rollup_updated',
        '0x16435b45f7482047f839a6a19d291442627200f52cad2803c595150d0d440eb3', 'allow_list_enabled_updated',
        '0xd9739f45a01ce092c5cdb3d68f63d63d21676b1c6c0b4f9cbc6be4cf5449595a', 'allow_list_address_set',
        '0x9077d36bc00859b5c3f320310707208543dd35092cb0a0fe117d0c6a558b148b', 'pause_toggled',
        '0xab1ea65fd25ce96d303e895d1bd43edddb89841544a3705d3e61fc947a5fc25b', 'rewrite_toggled',
        '0x28bcc5626d357efe966b4b0876aa1ee8ab99e26da4f131f6a2623f1800701c21', 'batch_poster_set',
        '0xeb12a9a53eec138c91b27b4f912a257bd690c18fc8bde744be92a0365eb9b87e', 'sequencer_set',
        '0x3cd6c184800297a0f2b00926a683cbe76890bb7fd01480ac0a10ed6c8f7f6659', 'batch_poster_manager_set',
        '0xea8787f128d10b2cc0317b0c3960f9ad447f7f6c1ed189db1083ccffd20f456e', 'owner_function_called',
        '0xaa6a58dad31128ff7ecc2b80987ee6e003df80bc50cd8d0b0d1af0e07da6d19d', 'max_time_variation_set',
        '0xaa7a2d8175dee3b637814ad6346005dfcc357165396fb8327f649effe8abcf85', 'buffer_config_set',
        '0xabca9b7986bc22ad0160eb0cb88ae75411eacfba4052af0b457a9335ef655722', 'set_valid_keyset',
        '0x5cb4218b272fd214168ac43e90fb4d05d6c36f0b17ffb4c2dd07c234d744eb2a', 'invalidate_keyset',
        '0x0d9690f97165f35991ae60d2a97e04aff472c08729722a9236ff1bc8b9ba90c0', 'validators_set',
        '0x016436ae56a1958a8efa3965e4839a8a90009e0a225fd19fe89b701c99f3e6e9', 'validator_whitelist_disabled_set',
        '0x54404e5f5326112dad416747228f2fcd704e702c56bf0673ce7e531108e07c1b', 'base_stake_set',
        '0xa65727a75a71361b541984b5db16e2bd4a6a013f072fe8bb097eafd3844b7697', 'confirm_period_blocks_set',
        '0x238dc443e1da4236615831e66e5dd5ed97848f0eec72bcb57efa87438fca6873', 'minimum_assertion_period_set',
        '0x43f7dc42145cd896e425c1ba47e44ad7fac3214c8993455b88ea382f68a5ed33', 'validator_afk_blocks_set',
        '0x7c4db9e8738aa15b72d17ae77a824047a59f8657e14b5a5a75cb6d08213a1db7', 'wasm_module_root_set',
        '0x0b0f78bec1daf434a03f0d26fd75936a5391ef694a7ce32a964a316f40b530dd', 'loser_stake_escrow_set',
        '0xd3ab4cbe1b6f519eb43f09ded17a12e81b811e297063ada2d65dddef5b612c7c', 'any_trust_fast_confirmer_set',
        '0xe86d63ef871123954e3c79261a2ad29d42552412045093f9e7f3ba09a4598742', 'challenge_manager_set',
        '0x0bff4fc5e4cd8fc762bca2b6ff29e3b73a463474097b3f1e972ed2a167b534a7', 'outbox_set',
        '0xfe29ae11ccc2c860bf49dbf67ca96fa1db99cb935b0a7c02e3fad38ea80d6c25', 'old_outbox_removed',
        '0xce7e7eac3fe4e3d77ad155523b4ddb4446965e38cbc7c8a484bb82dc817637ef', 'delayed_inbox_set',
        '0x9cf43f86b7edba7593cadbd304522caa8a94db8ec03e204762b19c6955f2c345', 'inbox_set',
        '0x82740fc8dc15b355f3eb60cd600d43cd104e6906458cccd4cb51bcd1384c0c34', 'sequencer_inbox_set',
        '0xe5256bb4fdac498ff91fac1e162648b613c54eae8e784a5e73ca9ffcb0a08a6e', 'assertion_force_created',
        '0x0ef6ac64bd6b0fa95ed37aa19a1b16613fb89e2269c92639a9d516a64fea4938', 'assertion_force_confirmed',
        '0x53e7f63f13f0c1bf266cf49783f9c98757c2adbe729a1358bc92635b2b4d7352', 'stakers_force_refunded',
        '0xd957cf2340073335d256f72a9ef89cf1a43c31143341a6a53575ef33e987beb8', 'user_stake_updated',
        '0xebd093d389ab57f3566918d2c379a2b4d9539e8eb95efad9d5e465457833fde6', 'user_stake_updated',
        '0xf7eed2a7fabbf1bec8d55ed5e785cc76622376dde5df4ff15470551e030b8134', 'upgraded_secondary',
        '0xfc1b83c11d99d08a938e0b82a0bd45f822f71ff5abf23f999c93c4533d752464', 'rollup_initialized',
        '0x812ca95fe4492a9e2d1f2723c2c40c03a60a27b059581ae20ac4e4d73bfba354', 'gateway_set',
        '0x3a8f8eb961383a94d41d193e16a3af73eaddfd5764a4c640257323a1603ac331', 'default_gateway_updated',
        '0x37389c47920d5cc3229678a0205d0455002c07541a4139ebdce91ac227465777', 'whitelist_source_updated',
        '0x0dd664a155dd89526bb019e22b00291bb7ca9d07ba3ec4a1a76b410da9797ceb', 'token_set',
        '0x4d7dbdcc249630ec373f584267f10abf44938de920c32562f5aee93959c25258', 'target_call_executed',
        '0x49f6851d1cd01a518db5bdea5cffbbe90276baa2595f74250b7472b96806302e', 'upgrade_executed'
    ) AS event_names,
contracts AS (
    SELECT DISTINCT address, chain
    FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
    WHERE protocol = 'arbitrum'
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
        data
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND address GLOBAL IN (SELECT address FROM contracts)
        AND mapContains(event_names, topic0)
),
blocks AS (
    SELECT block_number, block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND block_number GLOBAL IN (SELECT block_number FROM logs)
),
decoded AS (
    SELECT
        c.chain AS chain,
        l.block_number AS block_number,
        l.transaction_index AS transaction_index,
        l.transaction_hash AS transaction_hash,
        l.log_index AS log_index,
        l.address AS contract,
        l.topic0 AS topic0,
        l.topic1 AS topic1,
        l.topic2 AS topic2,
        l.data AS data,
        event_names[l.topic0] AS event_name,
        lower(coalesce(l.data, '0x')) AS d,
        lower(concat('0x', substring(coalesce(l.topic1, ''), 27, 40))) AS topic1_address,
        lower(concat('0x', substring(coalesce(l.topic2, ''), 27, 40))) AS topic2_address,
        reinterpretAsUInt256(reverse(unhex(substring(coalesce(l.topic1, ''), 3, 64)))) AS topic1_uint,
        concat('0x', substring(d, 27, 40)) AS word0_address,
        reinterpretAsUInt256(reverse(unhex(substring(d, 3, 64)))) AS word0,
        reinterpretAsUInt256(reverse(unhex(substring(d, 67, 64)))) AS word1,
        -- The address lists start with a byte offset in word0, and ValidatorsSet's
        -- flags with another in word1. Each list is a length word, then its items.
        event_name IN ('validators_set', 'stakers_force_refunded') AS has_list,
        toUInt32(intDiv(word0, 32)) AS list_word,
        toUInt32(intDiv(word1, 32)) AS flags_word,
        toUInt16(if(has_list, reinterpretAsUInt256(reverse(unhex(substring(d, 3 + 64 * list_word, 64)))), 1)) AS item_count,
        arrayJoin(range(item_count)) AS item_index,
        concat('0x', substring(d, 3 + 64 * (list_word + 1 + item_index) + 24, 40)) AS list_address,
        reinterpretAsUInt256(reverse(unhex(substring(d, 3 + 64 * (flags_word + 1 + item_index), 64)))) != 0 AS validator_enabled
    FROM logs AS l
    GLOBAL INNER JOIN contracts AS c ON l.address = c.address
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    e.chain AS chain,
    toUInt32(e.block_number) AS block_number,
    b.block_date_time AS block_date_time,
    toUInt32(e.transaction_index) AS transaction_index,
    e.transaction_hash AS transaction_hash,
    e.log_index AS log_index,
    e.item_index AS item_index,
    e.contract AS contract,
    e.event_name AS event_name,
    CAST(multiIf(
        e.has_list, e.list_address,
        e.event_name IN ('inbox_toggle', 'outbox_toggle', 'allow_list_address_set', 'user_stake_updated',
            'upgraded_secondary', 'gateway_set', 'token_set', 'target_call_executed', 'upgrade_executed'), e.topic1_address,
        e.event_name IN ('sequencer_inbox_updated', 'rollup_updated', 'batch_poster_set',
            'sequencer_set', 'batch_poster_manager_set', 'loser_stake_escrow_set', 'any_trust_fast_confirmer_set',
            'challenge_manager_set', 'outbox_set', 'old_outbox_removed', 'delayed_inbox_set', 'inbox_set',
            'sequencer_inbox_set', 'default_gateway_updated', 'whitelist_source_updated'), e.word0_address,
        NULL
    ) AS Nullable(String)) AS subject_address,
    CAST(multiIf(
        e.event_name IN ('gateway_set', 'token_set'), e.topic2_address,
        e.event_name = 'user_stake_updated' AND e.topic2 IS NOT NULL, e.topic2_address,
        NULL
    ) AS Nullable(String)) AS related_address,
    CAST(multiIf(
        e.event_name = 'validators_set', e.validator_enabled,
        e.event_name IN ('inbox_toggle', 'outbox_toggle', 'allow_list_enabled_updated', 'allow_list_address_set',
            'pause_toggled', 'rewrite_toggled', 'validator_whitelist_disabled_set'), e.word0 != 0,
        e.event_name IN ('batch_poster_set', 'sequencer_set', 'delayed_inbox_set'), e.word1 != 0,
        NULL
    ) AS Nullable(Bool)) AS enabled,
    CAST(multiIf(
        e.event_name = 'owner_function_called', e.topic1_uint,
        e.event_name IN ('base_stake_set', 'confirm_period_blocks_set', 'minimum_assertion_period_set',
            'validator_afk_blocks_set', 'target_call_executed', 'upgrade_executed'), e.word0,
        e.event_name IN ('user_stake_updated', 'rollup_initialized'), e.word1,
        NULL
    ) AS Nullable(UInt256)) AS value,
    CAST(multiIf(
        e.event_name IN ('set_valid_keyset', 'invalidate_keyset', 'assertion_force_created', 'assertion_force_confirmed'), lower(assumeNotNull(e.topic1)),
        e.event_name IN ('wasm_module_root_set', 'rollup_initialized'), concat('0x', substring(e.d, 3, 64)),
        NULL
    ) AS Nullable(FixedString(66))) AS value_bytes32,
    e.topic0 AS topic0,
    e.data AS data
FROM decoded AS e
GLOBAL INNER JOIN blocks AS b ON e.block_number = b.block_number
