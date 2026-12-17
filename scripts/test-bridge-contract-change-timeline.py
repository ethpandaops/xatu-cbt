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
     '0x00000000000000000000000000000000000000c1', NULL, NULL, 0, NULL, '0x', NULL);""")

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
    (now(), 25200002, '2026-05-28 00:00:24', 1, '{TX}', 3, 0, '0x00000000000000000000000000000000000000f9', 'peer_set',
     '0x00000000000000000000000000000000000000f9', 30184, NULL, NULL, NULL, '0x{"00" * 12}{"f8" * 20}', NULL, NULL, NULL,
     NULL, NULL, NULL, [], []);""")

for task_start in (1800000000, 1800000600):
    for statement in render("fct_bridge_contract_change", task_start):
        print(statement + ";")
    if task_start == 1800000000:
        print("SELECT throwIf(count() != 13, 'fct_bridge_contract_change: first run wrote every change') FROM fct_bridge_contract_change FINAL;")
        print("DELETE FROM int_lighter_contract_change WHERE change = 'desert_mode';")
print(next(s for s in render("fct_bridge_contract_change", 1800000000) if s.lstrip().startswith("DELETE")) + ";")

checks = {
    "the second run replaced the first and dropped the change its source no longer has": (
        "count() = 12 AND min(updated_date_time) = toDateTime(1800000600) AND countIf(event_name = 'desert_mode') = 0"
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
    "an UpgradeExecutor call is an upgrade": f"countIf(address = '{ARB_UE}' AND change_type = 'upgrade' AND chain = 'arbitrum_one') = 1",
    "Lighter verifier, pause and unpause": (
        "countIf(chain = 'lighter' AND change_type = 'verifier' AND previous_value = '0x00000000000000000000000000000000000000d1' "
        "AND new_value = '0x00000000000000000000000000000000000000d2') = 1 "
        "AND countIf(chain = 'lighter' AND event_name = 'pause_ended' AND change_type = 'unpause') = 1 "
        "AND countIf(chain = 'lighter' AND event_name = 'pause_started' AND change_type = 'pause') = 1"
    ),
    "a LayerZero ULN config is a DVN config for app and endpoint": (
        f"countIf(chain = 'layerzero' AND change_type = 'dvn_config' AND subject = '{APP}@30110' AND new_value = "
        "'confirmations=15 required=0x00000000000000000000000000000000000000e1,0x00000000000000000000000000000000000000e2 "
        "optional= threshold=0') = 1"
    ),
    "a LayerZero delegate is a permission": "countIf(event_name = 'delegate_set' AND change_type = 'permission' AND new_value = '0x00000000000000000000000000000000000000f1') = 1",
    "an app outside the registry is still on the LayerZero chain": (
        "countIf(event_name = 'peer_set' AND chain = 'layerzero' AND protocol = 'layerzero_v2' AND label = '' AND change_type = 'config') = 1"
    ),
}
for name, condition in checks.items():
    print(f"SELECT throwIf(NOT ({condition}), 'fct_bridge_contract_change: {name}') FROM fct_bridge_contract_change FINAL;")
