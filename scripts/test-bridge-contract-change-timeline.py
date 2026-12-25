"""Check how fct_bridge_contract_change maps the Arbitrum, Lighter and LayerZero change models onto one timeline.

It loads one row per source event shape into the source tables and runs the model, removes one source row and
runs it again, then repeats the first run's cleanup late, and checks each row's change_type, subject, values and
registry fields, that the removed change is gone and that the late cleanup kept the second run's rows.

Run from the repository root with
python3 scripts/test-bridge-contract-change-timeline.py | clickhouse local --multiquery
"""

import re
from pathlib import Path

SOURCES = [
    "dim_bridge_contract",
    "int_bridge_contract_implementation",
    "int_bridge_contract_change",
    "int_arbitrum_config_event",
    "int_lighter_contract_change",
    "int_layerzero_config_change",
    "fct_bridge_contract_change",
]


def table(name):
    marker = f"CREATE TABLE {name}_local ON CLUSTER '{{cluster}}' ("
    ddl = next(t for t in (p.read_text() for p in Path("migrations").glob("*.up.sql")) if marker in t).split(marker)[1]
    columns = ddl.split(") ENGINE")[0]
    order = ddl.split("ORDER BY (")[1].split(")")[0]
    return f"CREATE TABLE {name} ({columns}) ENGINE=ReplacingMergeTree(updated_date_time) ORDER BY ({order});"


def render(name, task_start):
    sql = Path(f"models/transformations/{name}.sql").read_text().split("---\n", 2)[2]
    sql = re.sub(r"\{\{ if \.clickhouse\.cluster \}\}.*?\{\{ end \}\}", "", sql, flags=re.S)
    sql = re.sub(r'{{ index .dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r"\1", sql)
    sql = sql.replace("`{{ .self.database }}`.`{{ .self.table }}`", name)
    sql = sql.replace("{{ .env.NETWORK }}", "mainnet").replace("{{ .task.start }}", str(task_start))
    if "{{" in sql:
        raise ValueError(f"{name} has template left: {re.findall(r'{{.*?}}', sql)}")
    statements = [s.strip() for s in sql.split(";")]
    return [s for s in statements if s and not all(line.lstrip().startswith("--") for line in s.splitlines())]


ARB_UE = "0x3fffbadaf827559da092217e474760e2b2c3cedd"
ROBINHOOD_ROLLUP = "0x23a19d23e89166adedbdcb432518ab01e4272d94"
ROBINHOOD_INBOX = "0x1a07cc4bd17e0118bdb54d70990d2158abad7a2d"
LIGHTER_ROLLUP = "0x3b4d794a66304f130a4db8f2551b0070dfcf5ca7"
LZ_ENDPOINT = "0x1a44076050125825900e736c501f859c50fe728c"
LZ_SEND = "0xbb2ea70c9e858123480642cf96acbcce1372dce1"
APP = "0x6c96de32cea08842dcc4058c14d3aaad7fa41dee"
TX = "0x" + "ab" * 32
TX2 = "0x" + "ac" * 32
TX3 = "0x" + "ad" * 32
TX4 = "0x" + "ae" * 32
ARB_SEQ_INBOX = "0x1c479675ad559dc151f6ec7ed3fbf8cee79582b6"
ARB_BRIDGE = "0x8315177ab297ba92a06054ce80a67ed4dbd7ed3a"
OP_PORTAL = "0xbeb5fc579115071764c7423a4f12edde41f106ed"
SHARED_ASR = "0xc004d3d0ead9d2f9cdf4f59704c869aca139b52e"
SYSTEM_CONFIG = "0x229047fed2591dbec1ef1118d64f7af3db9eb290"
SHARED_LOCKBOX = "0x28cac9a54b762422239bac2698ce7afc72280624"
OTHER_APP = "0x00000000000000000000000000000000000000f9"
WORD = "0" * 63

for name in SOURCES:
    print(table(name))
print(render("dim_bridge_contract", 1700000000)[0] + ";")

print(f"""INSERT INTO int_arbitrum_config_event (updated_date_time, chain, block_number, block_date_time, transaction_index,
    transaction_hash, log_index, item_index, contract, event_name, subject_address, related_address, enabled, value,
    value_bytes32, topic0, data) VALUES
    (now(), 'robinhood_chain', 25000000, '2026-04-30 00:00:00', 1, '{TX}', 1, 0, '{ROBINHOOD_ROLLUP}', 'validators_set',
     '0x00000000000000000000000000000000000000a1', NULL, true, NULL, NULL, '0x', NULL),
    (now(), 'robinhood_chain', 25000000, '2026-04-30 00:00:00', 1, '{TX}', 1, 1, '{ROBINHOOD_ROLLUP}', 'validators_set',
     '0x00000000000000000000000000000000000000a2', NULL, false, NULL, NULL, '0x', NULL),
    (now(), 'robinhood_chain', 25000001, '2026-04-30 00:00:12', 1, '{TX}', 2, 0, '{ROBINHOOD_INBOX}', 'pause_toggled',
     NULL, NULL, true, NULL, NULL, '0x', NULL),
    (now(), 'robinhood_chain', 25000002, '2026-04-30 00:00:24', 1, '{TX}', 3, 0, '{ROBINHOOD_INBOX}', 'pause_toggled',
     NULL, NULL, false, NULL, NULL, '0x', NULL),
    (now(), 'arbitrum_one', 25000003, '2026-04-30 00:00:36', 1, '{TX}', 4, 0, '0x4dceb440657f21083db8add07665f8ddbe1dcfc0',
     'wasm_module_root_set', NULL, NULL, NULL, NULL, '0x{"db" * 32}', '0x', NULL),
    (now(), 'arbitrum_one', 25000004, '2026-04-30 00:00:48', 1, '{TX}', 5, 0, '{ARB_UE}', 'upgrade_executed',
     '0x00000000000000000000000000000000000000c1', NULL, NULL, 0, NULL, '0x', NULL),
    (now(), 'arbitrum_one', 25000005, '2026-04-30 00:01:00', 1, '{TX2}', 6, 0, '{ARB_SEQ_INBOX}', 'batch_poster_set',
     '0x00000000000000000000000000000000000000c2', NULL, true, NULL, NULL, '0x', NULL),
    (now(), 'arbitrum_one', 25000005, '2026-04-30 00:01:00', 1, '{TX2}', 7, 0, '{ARB_SEQ_INBOX}', 'owner_function_called',
     NULL, NULL, NULL, 1, NULL, '0x', NULL),
    (now(), 'arbitrum_one', 25000006, '2026-04-30 00:01:12', 1, '{TX3}', 8, 0, '{ARB_SEQ_INBOX}', 'owner_function_called',
     NULL, NULL, NULL, 5, NULL, '0x', NULL),
    (now(), 'arbitrum_one', 25000007, '2026-04-30 00:01:24', 1, '{TX4}', 9, 0, '{ARB_BRIDGE}', 'outbox_toggle',
     '0x00000000000000000000000000000000000000c3', NULL, true, NULL, NULL, '0x', NULL),
    (now(), 'arbitrum_one', 25000008, '2026-04-30 00:01:36', 1, '{TX4}', 10, 0, '{ARB_BRIDGE}', 'upgraded_secondary',
     '0x00000000000000000000000000000000000000c4', NULL, NULL, NULL, NULL, '0x', NULL),
    (now(), 'arbitrum_one', 25000009, '2026-04-30 00:01:48', 1, '{TX4}', 11, 0, '0x4dceb440657f21083db8add07665f8ddbe1dcfc0',
     'user_stake_updated', '0x00000000000000000000000000000000000000c5', NULL, NULL, 1, NULL, '0x', NULL);""")

print(f"""INSERT INTO int_lighter_contract_change (updated_date_time, chain, block_number, block_date_time, transaction_index,
    transaction_hash, contract, contract_role, change, previous_value, new_value) VALUES
    (now(), 'lighter', 25100000, '2026-05-14 00:00:00', 1, '{TX}', '{LIGHTER_ROLLUP}', 'rollup', 'verifier',
     '0x00000000000000000000000000000000000000d1', '0x00000000000000000000000000000000000000d2'),
    (now(), 'lighter', 25100001, '2026-05-14 00:00:12', 1, '{TX}', '{LIGHTER_ROLLUP}', 'rollup', 'pause_ended', '', '2'),
    (now(), 'lighter', 25100002, '2026-05-14 00:00:24', 1, '{TX}', '{LIGHTER_ROLLUP}', 'rollup', 'desert_mode', 'false', 'true'),
    (now(), 'lighter', 25100003, '2026-05-14 00:00:36', 1, '{TX}', '{LIGHTER_ROLLUP}', 'rollup', 'pause_started', '', '1 until 1779000000');""")

print(f"""INSERT INTO int_layerzero_config_change (updated_date_time, block_number, block_date_time, transaction_index,
    transaction_hash, log_index, entry_index, contract, event_name, oapp, eid, library, expiry, delegate, peer, executor,
    max_message_size, confirmations, required_dvn_count, optional_dvn_count, optional_dvn_threshold, required_dvns,
    optional_dvns) VALUES
    (now(), 25200000, '2026-05-28 00:00:00', 1, '{TX}', 1, 0, '{LZ_SEND}', 'uln_config_set', '{APP}', 30110, NULL, NULL,
     NULL, NULL, NULL, NULL, 15, 2, 0, 0, ['0x00000000000000000000000000000000000000e1', '0x00000000000000000000000000000000000000e2'], []),
    (now(), 25200001, '2026-05-28 00:00:12', 1, '{TX}', 2, 0, '{LZ_ENDPOINT}', 'delegate_set', '{APP}', NULL, NULL, NULL,
     '0x00000000000000000000000000000000000000f1', NULL, NULL, NULL, NULL, NULL, NULL, NULL, [], []),
    (now(), 25200002, '2026-05-28 00:00:24', 1, '{TX}', 3, 0, '{OTHER_APP}', 'peer_set',
     '{OTHER_APP}', 30184, NULL, NULL, NULL, '0x{"00" * 12}{"f8" * 20}', NULL, NULL, NULL,
     NULL, NULL, NULL, [], []),
    (now(), 25200003, '2026-05-28 00:00:36', 1, '{TX}', 4, 0, '{APP}', 'peer_set',
     '{APP}', 30184, NULL, NULL, NULL, '0x{"00" * 12}{"f7" * 20}', NULL, NULL, NULL,
     NULL, NULL, NULL, [], []),
    (now(), 25200004, '2026-05-28 00:00:48', 1, '{TX}', 5, 0, '{LZ_SEND}', 'uln_config_set', '{APP}', 30101, NULL, NULL,
     NULL, NULL, NULL, NULL, 0, 255, 0, 0, [], []),
    (now(), 25200006, '2026-05-28 00:01:12', 1, '{TX}', 7, 0, '{LZ_SEND}', 'uln_config_set', '{APP}', 30102, NULL, NULL,
     NULL, NULL, NULL, NULL, 18446744073709551615, 0, 255, 0, [], []),
    (now(), 25200005, '2026-05-28 00:01:00', 1, '{TX}', 6, 0, '{LZ_SEND}', 'executor_config_set', '{APP}', 30101, NULL, NULL,
     NULL, NULL, '0x00000000000000000000000000000000000000e9', 10000, NULL, NULL, NULL, NULL, [], []);""")

print(f"""INSERT INTO int_bridge_contract_change (updated_date_time, block_number, block_date_time, transaction_index,
    transaction_hash, log_index, chain, role, address, event_name, change_type, new_address, previous_address, topic0,
    topic1, topic2, topic3, data) VALUES
    (now(), 25300000, '2026-06-11 00:00:00', 1, '{TX}', 1, 'op_mainnet', 'portal', '{OP_PORTAL}', 'respected_game_type_set',
     'config', '', '', '0x049fe9dd413cdf037cce27011cc1790c753118272f3630e6e8bdfa5e82081760', '0x{WORD}1', '0x{"0" * 56}6792914f', '', '0x'),
    (now(), 26630000, '2026-12-14 17:30:00', 1, '{TX}', 2, 'op_mainnet', 'anchor_state_registry', '{SHARED_ASR}',
     'respected_game_type_set', 'config', '', '', '0xcee0703b5e4bad4efededab85c9fd1aec17dee7c5f6c584330e0509b677745a2',
     '', '', '', '0x{WORD}1'),
    (now(), 25300001, '2026-06-11 00:00:12', 1, '{TX}', 3, 'op_mainnet', 'system_config', '{SYSTEM_CONFIG}', 'config_update',
     'config', '', '', '0x1d2b0bda21d56b8bd12d4f94ebacffdfb35f5e226f84b461103bb8beab6353be', '0x{WORD}0', '0x{WORD}0', '',
     '0x{WORD[:-2]}20{WORD}20{"0" * 24}{"ab" * 20}'),
    (now(), 26629000, '2026-12-14 14:05:35', 1, '{TX}', 4, 'op_mainnet', 'eth_lockbox', '{SHARED_LOCKBOX}', 'initialized',
     'initialize', '', '', '0x7f26b83ff96e1f2b6a682f133852f6798a09c465da95921460cefb3847402498', '', '', '', '0x{WORD}1');""")

ERA = "0x32400084c286cf3e17e7b677ea9583e60a000324"
KATANA = "0x100d3ca4f97776a40a7d93db4abf0fea34230666"
MANTLE = "0x31d543e7be1da6efdc2206ef7822879045b9f481"
LINEA = "0xd19d4b5d358258f05d7b411e21a1460d11b0876f"
SCROLL = "0xa13baf47339d63b743e7da8741db5456dac1e556"
safeguards = [
    # Real: ZKsync Era turned its second proof system off on 22 Dec 2026, Katana turned optimistic mode on and off in
    # February, and Linea set its limit to 10,000 ETH. The rest have not happened on mainnet.
    ("zksync_era", ERA, "disabled_proof_systems_set", "0x9e1ae22c", f"0x{WORD}0", f"0x{WORD}2", "0x"),
    ("katana", KATANA, "optimistic_mode_set", "0x26cf5e39", "", "", "0x"),
    ("katana", KATANA, "optimistic_mode_set", "0x334fa04f", "", "", "0x"),
    ("linea", LINEA, "withdrawal_limit_set", "0xbc3dc0cb", "0x" + "0" * 24 + "89" * 20, "",
     f"0x{10_000 * 10**18:064x}{WORD}0{WORD}0"),
    ("mantle", MANTLE, "optimistic_mode_set", "0x1f5c872f", f"0x{WORD}1", "", f"0x{43200:064x}"),
    ("mantle", MANTLE, "finalization_period_seconds_set", "0x0f2c4300", "", "", f"0x{43200:064x}{60:064x}"),
    ("scroll", SCROLL, "enforced_batch_mode_set", "0xd6756219", "", "", f"0x{WORD}1{WORD}7"),
]
events = dict(re.findall(r"\('(0x\w{8})(\w{56})', '\w+', 'safeguard'", Path("models/transformations/int_bridge_contract_change.sql").read_text()))
for i, (chain, address, event, topic0, topic1, topic2, data) in enumerate(safeguards):
    print("INSERT INTO int_bridge_contract_change (updated_date_time, block_number, block_date_time, transaction_index,"
          " transaction_hash, log_index, chain, role, address, event_name, change_type, topic0, topic1, topic2, data) VALUES"
          f" (now(), 26690000, '2026-12-23 02:00:00', 1, '{TX}', {100 + i}, '{chain}', 'rollup', '{address}', '{event}',"
          f" 'safeguard', '{topic0}{events[topic0]}', '{topic1}', '{topic2}', '{data}');")

DERIVE = "0xd330145c17fb6ef2a21acf1275ce683a305f58bb"
PROVERS = ("0x" + "a1" * 20, "0x" + "a2" * 20, "0x" + "a3" * 20)
# Mantle approved one proposer and removed another in December, and Derive's event only adds.
for i, (address, prover, data) in enumerate(((MANTLE, PROVERS[0], f"0x{WORD}1"), (MANTLE, PROVERS[1], f"0x{WORD}0"), (DERIVE, PROVERS[2], "0x"))):
    print("INSERT INTO int_bridge_contract_change (updated_date_time, block_number, block_date_time, transaction_index,"
          " transaction_hash, log_index, chain, role, address, event_name, change_type, new_address, data) VALUES"
          f" (now(), 26690000, '2026-12-23 02:00:00', 1, '{TX}', {200 + i}, 'mantle', 'rollup', '{address}', 'prover_set',"
          f" 'role', '{prover}', '{data}');")

for task_start in (1800000000, 1800000600):
    for statement in render("fct_bridge_contract_change", task_start):
        print(statement + ";")
    if task_start == 1800000000:
        print("SELECT throwIf(count() != 33, 'fct_bridge_contract_change: first run wrote every change') FROM fct_bridge_contract_change FINAL;")
        print("DELETE FROM int_lighter_contract_change WHERE change = 'desert_mode';")
print(next(s for s in render("fct_bridge_contract_change", 1800000000) if s.lstrip().startswith("DELETE")) + ";")

checks = {
    "the second run replaced the first and dropped the change its source no longer has": (
        "count() = 32 AND min(updated_date_time) = toDateTime(1800000600) AND countIf(event_name = 'desert_mode') = 0"
    ),
    "Robinhood validators are permissions, one row per validator": (
        "countIf(chain = 'robinhood_chain' AND event_name = 'validators_set' AND change_type = 'permission' "
        "AND label = 'Rollup (BoLD)' AND protocol = 'arbitrum' "
        "AND ((subject = '0x00000000000000000000000000000000000000a1' AND new_value = 'true') "
        "OR (subject = '0x00000000000000000000000000000000000000a2' AND new_value = 'false'))) = 2"
    ),
    "pause_toggled splits into pause and unpause": (
        "countIf(event_name = 'pause_toggled' AND change_type = 'pause' AND block_number = 25000001) = 1 "
        "AND countIf(event_name = 'pause_toggled' AND change_type = 'unpause' AND block_number = 25000002) = 1"
    ),
    "the wasm module root is a verifier change": f"countIf(change_type = 'verifier' AND new_value = '0x{'db' * 32}') = 1",
    "an UpgradeExecutor call is an upgrade naming its action": (
        f"countIf(address = '{ARB_UE}' AND change_type = 'upgrade' AND chain = 'arbitrum_one' "
        "AND new_value = '0x00000000000000000000000000000000000000c1' AND subject = '') = 1"
    ),
    "an owner call another event describes is dropped, a lone one is kept": (
        f"countIf(address = '{ARB_SEQ_INBOX}' AND event_name = 'owner_function_called') = 1 "
        f"AND countIf(address = '{ARB_SEQ_INBOX}' AND event_name = 'owner_function_called' AND new_value = '5' "
        "AND change_type = 'admin') = 1 "
        f"AND countIf(address = '{ARB_SEQ_INBOX}' AND event_name = 'batch_poster_set' AND change_type = 'permission') = 1"
    ),
    "an outbox toggle is a custody change": f"countIf(address = '{ARB_BRIDGE}' AND event_name = 'outbox_toggle' AND change_type = 'custody') = 1",
    "secondary upgrades and stake updates stay out": "countIf(event_name IN ('upgraded_secondary', 'user_stake_updated')) = 0",
    "both respected game type events read the game type": (
        f"countIf(event_name = 'respected_game_type_set' AND change_type = 'game_type' AND new_value = '1' "
        f"AND address IN ('{OP_PORTAL}', '{SHARED_ASR}')) = 2"
    ),
    "a SystemConfig update names its type and value": (
        f"countIf(address = '{SYSTEM_CONFIG}' AND event_name = 'config_update' AND subject = '0' "
        f"AND new_value = '0x{'0' * 24}{'ab' * 20}') = 1"
    ),
    "a change before the first registry block of a contract takes its first registry row": (
        f"countIf(address = '{SHARED_LOCKBOX}' AND event_name = 'initialized' AND label = 'ETHLockbox (shared)' "
        "AND chain = 'op_mainnet' AND change_type = 'initialize') = 1"
    ),
    "Lighter verifier, pause and unpause": (
        "countIf(chain = 'lighter' AND change_type = 'verifier' AND previous_value = '0x00000000000000000000000000000000000000d1' "
        "AND new_value = '0x00000000000000000000000000000000000000d2') = 1 "
        "AND countIf(chain = 'lighter' AND event_name = 'pause_ended' AND change_type = 'unpause') = 1 "
        "AND countIf(chain = 'lighter' AND event_name = 'pause_started' AND change_type = 'pause') = 1"
    ),
    "a LayerZero ULN config is a DVN config for app and endpoint": (
        f"countIf(chain = 'layerzero' AND change_type = 'dvn_config' AND subject = '{APP}@30110' AND new_value = "
        "'confirmations=15 required=0x00000000000000000000000000000000000000e1,0x00000000000000000000000000000000000000e2 "
        "optional=default threshold=0') = 1"
    ),
    "a LayerZero delegate is a permission": "countIf(event_name = 'delegate_set' AND change_type = 'permission' AND new_value = '0x00000000000000000000000000000000000000f1') = 1",
    "LayerZero keeps registry apps and leaves other apps out": (
        f"countIf(event_name = 'peer_set' AND address = '{APP}' AND chain = 'layerzero' AND label = 'USDT0 OFTAdapter' "
        "AND change_type = 'config') = 1 "
        f"AND countIf(address = '{OTHER_APP}') = 0"
    ),
    "an app ULN config reads its defaults and none": (
        f"countIf(change_type = 'dvn_config' AND subject = '{APP}@30101' "
        "AND new_value = 'confirmations=default required=none optional=default threshold=0') = 1 "
        f"AND countIf(change_type = 'dvn_config' AND subject = '{APP}@30102' "
        "AND new_value = 'confirmations=none required=default optional=none threshold=0') = 1"
    ),
    "a proof system turned off, and optimistic mode turned on and off, keep their values": (
        f"countIf(address = '{ERA}' AND change_type = 'safeguard' AND previous_value = '0' AND new_value = '2') = 1 "
        f"AND countIf(address = '{KATANA}' AND event_name = 'optimistic_mode_set' AND new_value = 'true') = 1 "
        f"AND countIf(address = '{KATANA}' AND event_name = 'optimistic_mode_set' AND new_value = 'false') = 1 "
        f"AND countIf(address = '{MANTLE}' AND event_name = 'optimistic_mode_set' AND new_value = 'true') = 1 "
        f"AND countIf(address = '{SCROLL}' AND event_name = 'enforced_batch_mode_set' AND new_value = 'true') = 1"
    ),
    "a prover keeps whether it was added or removed": (
        " AND ".join(
            f"countIf(event_name = 'prover_set' AND change_type = 'permission' AND subject = '{p}' AND new_value = '{v}') = 1"
            for p, v in zip(PROVERS, ("true", "false", "true"))
        )
    ),
    "a delay and a limit read as numbers": (
        f"countIf(address = '{MANTLE}' AND previous_value = '43200' AND new_value = '60') = 1 "
        f"AND countIf(address = '{LINEA}' AND new_value = '10000000000000000000000') = 1"
    ),
    "an executor setting is config, not DVN config": "countIf(event_name = 'executor_config_set' AND change_type = 'config') = 1",
}
for name, condition in checks.items():
    print(f"SELECT throwIf(NOT ({condition}), 'fct_bridge_contract_change: {name}') FROM fct_bridge_contract_change FINAL;")
