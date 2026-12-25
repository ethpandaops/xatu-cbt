ALTER TABLE fct_bridge_contract_change_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `change_type` 'upgrade (new code), admin (proxy admin, Safe signers, guards and modules, governance), owner, pause, unpause, permission (roles, allowlists, validators, provers, sequencers, delegates), initialize, custody (moving bridged funds, or authorising the contracts that can move them), verifier, safeguard (a proof check, delay or limit that stands between a claim and its payout), game_type, dvn_config (LayerZero DVNs and confirmations) or config';

ALTER TABLE fct_bridge_contract_change ON CLUSTER '{cluster}'
    COMMENT COLUMN `change_type` 'upgrade (new code), admin (proxy admin, Safe signers, guards and modules, governance), owner, pause, unpause, permission (roles, allowlists, validators, provers, sequencers, delegates), initialize, custody (moving bridged funds, or authorising the contracts that can move them), verifier, safeguard (a proof check, delay or limit that stands between a claim and its payout), game_type, dvn_config (LayerZero DVNs and confirmations) or config';

ALTER TABLE int_bridge_contract_change_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `change_type` 'upgrade, admin, role, pause, initialize, config, custody, verifier or safeguard';

ALTER TABLE int_bridge_contract_change ON CLUSTER '{cluster}'
    COMMENT COLUMN `change_type` 'upgrade, admin, role, pause, initialize, config, custody, verifier or safeguard';
