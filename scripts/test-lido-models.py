"""Run the Lido models on mainnet log fixtures and check what they decode.

Run from the repository root with
python3 scripts/test-lido-models.py | clickhouse local --multiquery

Logs are real mainnet rows. Expected values come from parsing the same hex in Python,
not from the models. Rows marked synthetic exercise paths the real rows do not reach.
"""

import re
from pathlib import Path

NETWORK = "mainnet"
VAULT = "0xb9d7934878b5fb9610b3fe8a5e441e8fad7e293f"

KEY_218811 = "0xb6daf3a20ad318f5c0cf83260cdab45d4ec2512e543f5f513a28dfb519ee397ff866288908cf4e850b57b43be429b1b4"
KEY_218812 = "0xad174eeba31240a66d0de4194c93624978cb1b00667f9624e8f3811a0cababc55afd56cee1ba108cb81956495557f9ff"

# block_number, transaction_hash, log_index, address, topic0, topic1, topic2, topic3, data
LOGS = [
    # ValidatorExitRequest from the exit bus oracle for validators 218811 and 218812.
    (26645740, "0x32116a7f0dc3a713a427b3897ab84b4812b8ea4191695e66abd4ce667987c5a2", 249, "0x0de4ea0184c2ad0baca7183356aea5b8d5bf5c6e",
     "0x96395f55c4997466e5035d777f0e1ba82b8cae217aaad05cf07839eb7c75bcf2", "0x0000000000000000000000000000000000000000000000000000000000000001",
     "0x0000000000000000000000000000000000000000000000000000000000000000", "0x00000000000000000000000000000000000000000000000000000000000356bb",
     "0x0000000000000000000000000000000000000000000000000000000000000040000000000000000000000000000000000000000000000000000000006b230a270000000000000000000000000000000000000000000000000000000000000030b6daf3a20ad318f5c0cf83260cdab45d4ec2512e543f5f513a28dfb519ee397ff866288908cf4e850b57b43be429b1b400000000000000000000000000000000"),
    (26645740, "0x32116a7f0dc3a713a427b3897ab84b4812b8ea4191695e66abd4ce667987c5a2", 250, "0x0de4ea0184c2ad0baca7183356aea5b8d5bf5c6e",
     "0x96395f55c4997466e5035d777f0e1ba82b8cae217aaad05cf07839eb7c75bcf2", "0x0000000000000000000000000000000000000000000000000000000000000001",
     "0x0000000000000000000000000000000000000000000000000000000000000000", "0x00000000000000000000000000000000000000000000000000000000000356bc",
     "0x0000000000000000000000000000000000000000000000000000000000000040000000000000000000000000000000000000000000000000000000006b230a270000000000000000000000000000000000000000000000000000000000000030ad174eeba31240a66d0de4194c93624978cb1b00667f9624e8f3811a0cababc55afd56cee1ba108cb81956495557f9ff00000000000000000000000000000000"),
    # Synthetic: a request for validator 218813 after its exit started.
    (26646400, "0x" + "44" * 32, 3, "0x0de4ea0184c2ad0baca7183356aea5b8d5bf5c6e",
     "0x96395f55c4997466e5035d777f0e1ba82b8cae217aaad05cf07839eb7c75bcf2", "0x0000000000000000000000000000000000000000000000000000000000000001",
     "0x0000000000000000000000000000000000000000000000000000000000000000", "0x00000000000000000000000000000000000000000000000000000000000356bd",
     "0x0000000000000000000000000000000000000000000000000000000000000040000000000000000000000000000000000000000000000000000000006b231a5b0000000000000000000000000000000000000000000000000000000000000030" + "bb" * 48 + "0" * 32),
    # Synthetic: a second request for 218811, after its first.
    (26646553, "0x" + "88" * 32, 1, "0x0de4ea0184c2ad0baca7183356aea5b8d5bf5c6e",
     "0x96395f55c4997466e5035d777f0e1ba82b8cae217aaad05cf07839eb7c75bcf2", "0x0000000000000000000000000000000000000000000000000000000000000001",
     "0x0000000000000000000000000000000000000000000000000000000000000000", "0x00000000000000000000000000000000000000000000000000000000000356bb",
     "0x0000000000000000000000000000000000000000000000000000000000000040000000000000000000000000000000000000000000000000000000006b231a5b0000000000000000000000000000000000000000000000000000000000000030" + KEY_218811[2:] + "0" * 32),
    # The same event from another contract, for validator 2178855, which is not Lido's.
    (26642343, "0xa68c2683a786d25dd38c1c7714526447421d34ff1b9dbea06d7f87fe6e7df2df", 391, "0xec5a321358f1e8b60ae458171521f99c7bad4bbe",
     "0x96395f55c4997466e5035d777f0e1ba82b8cae217aaad05cf07839eb7c75bcf2", "0x0000000000000000000000000000000000000000000000000000000000000001",
     "0x0000000000000000000000000000000000000000000000000000000000000000", "0x0000000000000000000000000000000000000000000000000000000000213f27",
     "0x0000000000000000000000000000000000000000000000000000000000000040000000000000000000000000000000000000000000000000000000006b226a670000000000000000000000000000000000000000000000000000000000000030a0f8c91ddb21b6a044eb81573f153420ffa9192dae72ebcf8b3493115fafd36e5185d7a67b4daf25c82fdc553f3a484a00000000000000000000000000000000"),
    # Withdrawal queue: a request, a finalization and a claim.
    (26646553, "0x8c243c0e660e4ff539e1fa4267756d038a062b9e3879c1faea0f16cdaa0bbe19", 448, "0x889edc2edab5f40e902b864ad4d7ade8e412f9b1",
     "0xf0cb471f23fb74ea44b8252eb1881a2dca546288d9f6e90d1a0e82fe0ed342ab", "0x0000000000000000000000000000000000000000000000000000000000023601",
     "0x0000000000000000000000001b7a4c3797236a1c37f8741c0be35c2c72736fff", "0x0000000000000000000000001b7a4c3797236a1c37f8741c0be35c2c72736fff",
     "0x0000000000000000000000000000000000000000000000241eb43745a092d8ad00000000000000000000000000000000000000000000001cd9622e8ed8e9a50b"),
    (26642853, "0xbff32124eb4cfeac159dc194ee1337ce03999c079b162544a18827317ab9068b", 340, "0x889edc2edab5f40e902b864ad4d7ade8e412f9b1",
     "0x197874c72af6a06fb0aa4fab45fd39c7cb61ac0992159872dc3295207da7e9eb", "0x000000000000000000000000000000000000000000000000000000000002322b",
     "0x000000000000000000000000000000000000000000000000000000000002322d", None,
     "0x0000000000000000000000000000000000000000000000a2a15d09519be00000000000000000000000000000000000000000000000000081f9aeeb081d141ab7000000000000000000000000000000000000000000000000000000006b22825b"),
    (26646369, "0xd37faa1dae55397dc8cb1c25bc4cdb507fc68d98259e084436114185d00d5eaa", 325, "0x889edc2edab5f40e902b864ad4d7ade8e412f9b1",
     "0x6ad26c5e238e7d002799f9a5db07e81ef14e37386ae03496d7a7ef04713e145b", "0x0000000000000000000000000000000000000000000000000000000000023210",
     "0x0000000000000000000000007e4be5f8c6f4acbdacab3954f3bf42bedd6e6b50", "0x0000000000000000000000007e4be5f8c6f4acbdacab3954f3bf42bedd6e6b50",
     "0x0000000000000000000000000000000000000000000000003ffb887a3bc59b0e"),
    # Synthetic: a claim sent to an address other than the owner.
    (26646400, "0x" + "33" * 32, 9, "0x889edc2edab5f40e902b864ad4d7ade8e412f9b1",
     "0x6ad26c5e238e7d002799f9a5db07e81ef14e37386ae03496d7a7ef04713e145b", "0x0000000000000000000000000000000000000000000000000000000000023211",
     "0x000000000000000000000000" + "ab" * 20, "0x000000000000000000000000" + "cd" * 20,
     "0x0000000000000000000000000000000000000000000000000de0b6b3a7640000"),
    # WithdrawalRequested from another contract.
    (22473065, "0xf0fe45980dd9632f50fb62cd39fe64296101d985aa363e46cebe9f66bd16bf86", 43, "0x1a446dbaa871cf0fe8322c4a4b6060839383c65d",
     "0xf0cb471f23fb74ea44b8252eb1881a2dca546288d9f6e90d1a0e82fe0ed342ab", "0x0000000000000000000000000000000000000000000000000000000000000001",
     "0x00000000000000000000000000cc564cb2b93b7ba5467b92d35dc845115b524d", "0x00000000000000000000000000cc564cb2b93b7ba5467b92d35dc845115b524d",
     "0x000000000000000000000000000000000000000000000000000aa87bee538000000000000000000000000000000000000000000000000000000aa87bee538000"),
    # The oracle report's events copied by another contract.
    (22473065, "0x" + "99" * 32, 1, "0x1a446dbaa871cf0fe8322c4a4b6060839383c65d",
     "0xff08c3ef606d198e316ef5b822193c489965899eb4e3c248cea1a4626c3eda50", "0x000000000000000000000000000000000000000000000000000000006b227d4b", None, None,
     "0x0000000000000000000000000000000000000000000000000000000000015180000000000000000000000000000000000000000000065f4cec5339a58d5918d300000000000000000000000000000000000000000007fa4d97878ad5eaa63041000000000000000000000000000000000000000000065ecde4ac6669252fb4d700000000000000000000000000000000000000000007f9cfdbd8376d098c44cc000000000000000000000000000000000000000000000002f20817cbb4eab6bb"),
    (22473065, "0x" + "99" * 32, 2, "0x1a446dbaa871cf0fe8322c4a4b6060839383c65d",
     "0x92dd3cb149a1eebd51fd8c2a3653fd96f30c4ac01d4f850fc16d46abd6c3e92f", "0x000000000000000000000000000000000000000000000000000000006b227d4b", None, None,
     "0x00000000000000000000000000000000000000000007f860b3828cb533c68c0000000000000000000000000000000000000000000007f87aa46078f6fdbdbe0000000000000000000000000000000000000000000000000946d690ed1589c600000000000000000000000000000000000000000000000001a8fa94da3946cbff000000000000000000000000000000000000000000000022faaba823eb478788"),
    # The oracle report of 2026-12-16: ETHDistributed and TokenRebased.
    (26642853, "0xbff32124eb4cfeac159dc194ee1337ce03999c079b162544a18827317ab9068b", 343, "0xae7ab96520de3a18e5e111b5eaab095312d7fe84",
     "0x92dd3cb149a1eebd51fd8c2a3653fd96f30c4ac01d4f850fc16d46abd6c3e92f", "0x000000000000000000000000000000000000000000000000000000006b227d4b", None, None,
     "0x00000000000000000000000000000000000000000007f860b3828cb533c68c0000000000000000000000000000000000000000000007f87aa46078f6fdbdbe0000000000000000000000000000000000000000000000000946d690ed1589c600000000000000000000000000000000000000000000000001a8fa94da3946cbff000000000000000000000000000000000000000000000022faaba823eb478788"),
    (26642853, "0xbff32124eb4cfeac159dc194ee1337ce03999c079b162544a18827317ab9068b", 370, "0xae7ab96520de3a18e5e111b5eaab095312d7fe84",
     "0xff08c3ef606d198e316ef5b822193c489965899eb4e3c248cea1a4626c3eda50", "0x000000000000000000000000000000000000000000000000000000006b227d4b", None, None,
     "0x0000000000000000000000000000000000000000000000000000000000015180000000000000000000000000000000000000000000065f4cec5339a58d5918d300000000000000000000000000000000000000000007fa4d97878ad5eaa63041000000000000000000000000000000000000000000065ecde4ac6669252fb4d700000000000000000000000000000000000000000007f9cfdbd8376d098c44cc000000000000000000000000000000000000000000000002f20817cbb4eab6bb"),
]

BLOCKS = {
    22473065: "2025-05-13 08:18:11", 26642343: "2026-12-16 10:39:35", 26642853: "2026-12-16 12:21:47",
    26645740: "2026-12-16 22:01:11", 26646369: "2026-12-17 00:07:35", 26646400: "2026-12-17 00:13:47",
    26646553: "2026-12-17 00:44:35",
}


# Synthetic dim_validator rows: index, pubkey, current withdrawal address.
OTHER = "0x19da234f19f59167c996146511258d090f8dc10f"
VALIDATORS = [
    (0, "0x" + "aa" * 48, VAULT),
    (218811, KEY_218811, VAULT),
    (218812, KEY_218812, VAULT),
    (218813, "0x" + "bb" * 48, VAULT),
    (218814, "0x" + "dd" * 48, VAULT),
    (218815, "0x" + "ee" * 48, VAULT),
    (218816, "0x" + "ff" * 48, VAULT),
    (218817, "0x" + "ab" * 48, VAULT),
    (999, "0x" + "99" * 48, OTHER),
    (1000, "0x" + "10" * 48, None),
    (2178855, "0x" + "cc" * 48, OTHER),
]

# Synthetic validator events: validator_index, event_type, slot, slot_start_date_time, counterparty.
VALIDATOR_EVENTS = [
    (218811, "deposit", 1000, "2021-08-11 00:00:23", None),
    (218811, "voluntary_exit", 13900000, "2026-12-17 00:00:23", None),
    (0, "voluntary_exit", 13800000, "2026-12-01 00:00:23", None),
    (218813, "voluntary_exit", 13850005, "2026-12-08 00:01:23", None),
    (218813, "exit_request", 13850000, "2026-12-08 00:00:23", None),
    (999, "slashed", 13860000, "2026-12-09 00:00:23", None),
    (2178855, "voluntary_exit", 13900001, "2026-12-17 00:00:35", None),
    # Consolidated into a Lido validator, into a validator outside Lido, and triggered with no request.
    (218814, "consolidation_source", 13870000, "2026-12-10 00:00:23", 218811),
    (218816, "consolidation_source", 13870001, "2026-12-10 00:00:35", 2178855),
    (218815, "exit_request", 13880000, "2026-12-12 00:00:23", None),
    (218817, "slashed", 13890000, "2026-12-14 00:00:23", None),
]

# Synthetic withdrawal queue for the daily rollup: event_name, from, to, stETH, shares, ETH, day.
ETH = 10**18
QUEUE = [
    ("requested", 1, 1, 10 * ETH, 8 * ETH, 0, "2026-01-01"),
    ("requested", 2, 2, 20 * ETH, 16 * ETH, 0, "2026-01-01"),
    ("requested", 3, 3, 30 * ETH, 24 * ETH, 0, "2026-01-02"),
    ("finalized", 1, 2, 0, 24 * ETH, 29 * ETH, "2026-01-02"),
    ("claimed", 1, 1, 0, 0, 9 * ETH, "2026-01-04"),
    ("finalized", 3, 3, 0, 24 * ETH, 30 * ETH, "2026-01-04"),
]


def log(block, log_index):
    return next(row for row in LOGS if row[0] == block and row[2] == log_index)


def word(data, n):
    return int(data[2 + 64 * n: 2 + 64 * (n + 1)], 16)


def sql_str(value):
    return "NULL" if value is None else f"'{value}'"


def render(name, start=0, end=30000000, task=1800000000):
    header, sql = Path(f"models/transformations/{name}.sql").read_text().split("---\n", 2)[1:]
    declared = set(re.findall(r'"\{\{\w+\}\}\.(\w+)"', header))
    missing = set(re.findall(r'{{ index .dep "{{\w+}}" "(\w+)"', sql)) - declared
    if missing:
        raise ValueError(f"{name} reads undeclared inputs {sorted(missing)}")
    sql = sql.split("\n\nDELETE FROM")[0]
    sql = re.sub(r'{{ index .dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r'\1', sql)
    sql = re.sub(
        r'{{ if eq \.env\.NETWORK "(\w+)" }}(.*?){{ else if eq \.env\.NETWORK "(\w+)" }}(.*?){{ else }}(.*?){{ end }}',
        lambda m: m[2] if m[1] == NETWORK else m[4] if m[3] == NETWORK else m[5],
        sql,
    )
    sql = sql.replace('`{{ .self.database }}`.`{{ .self.table }}`', name)
    sql = sql.replace('{{ .env.NETWORK }}', NETWORK).replace('{{ .task.start }}', str(task))
    sql = sql.replace('{{ .bounds.start }}', str(start)).replace('{{ .bounds.end }}', str(end))
    if "{{" in sql:
        raise ValueError(f"{name} has template syntax this script does not render")
    return sql.rstrip().rstrip(';')


def target(name):
    marker = f"CREATE TABLE {name}_local ON CLUSTER '{{cluster}}' ("
    migration = next(text for text in (p.read_text() for p in sorted(Path("migrations").glob("*.up.sql"))) if marker in text)
    ddl = migration.split(marker)[1]
    columns = ddl.split(') ENGINE')[0]
    key = ddl.split('ORDER BY ')[1].splitlines()[0]
    print(f"CREATE TABLE {name} ({columns}) ENGINE=ReplacingMergeTree(updated_date_time) ORDER BY {key};")


def check(sql, message):
    print(f"SELECT throwIf(NOT ifNull(({sql}), false), '{message}');")


def main():
    print("""
CREATE TABLE canonical_execution_logs (block_number UInt64, transaction_hash FixedString(66), log_index UInt32,
    address String, topic0 String, topic1 Nullable(String), topic2 Nullable(String), topic3 Nullable(String),
    data Nullable(String), meta_network_name String) ENGINE=ReplacingMergeTree ORDER BY (block_number, log_index);
CREATE TABLE canonical_execution_block (block_number UInt64, block_date_time DateTime64(3), meta_network_name String)
    ENGINE=ReplacingMergeTree ORDER BY block_number;
CREATE TABLE dim_validator (validator_index UInt32, pubkey String, withdrawal_address Nullable(String))
    ENGINE=ReplacingMergeTree ORDER BY validator_index;
CREATE TABLE fct_validator_event (validator_index UInt32, event_type String, slot UInt32, slot_start_date_time DateTime,
    counterparty_validator_index Nullable(UInt32))
    ENGINE=ReplacingMergeTree ORDER BY (validator_index, slot_start_date_time, event_type);
""")
    for name in ["int_lido_exit_request", "int_lido_withdrawal_queue_event",
                 "fct_lido_oracle_report", "fct_lido_withdrawal_queue_daily", "fct_lido_validator_exit"]:
        target(name)

    rows = ",\n".join(
        f"({b}, '{tx}', {li}, '{addr}', '{t0}', {sql_str(t1)}, {sql_str(t2)}, {sql_str(t3)}, '{data}', '{NETWORK}')"
        for b, tx, li, addr, t0, t1, t2, t3, data in LOGS
    )
    print(f"INSERT INTO canonical_execution_logs VALUES\n{rows};")
    # Another network's copy of every log must not be read.
    print("INSERT INTO canonical_execution_logs SELECT block_number, transaction_hash, log_index + 1000, address, topic0, "
          "topic1, topic2, topic3, data, 'hoodi' FROM canonical_execution_logs;")
    print("INSERT INTO canonical_execution_block VALUES " + ", ".join(f"({b}, '{t}', '{NETWORK}')" for b, t in BLOCKS.items()) + ";")
    print("INSERT INTO dim_validator VALUES " + ", ".join(
        f"({index}, '{pubkey}', {sql_str(address)})" for index, pubkey, address in VALIDATORS) + ";")
    print("INSERT INTO fct_validator_event VALUES " + ", ".join(
        f"({v}, '{t}', {s}, '{d}', {'NULL' if c is None else c})" for v, t, s, d, c in VALIDATOR_EVENTS) + ";")

    for name in ["int_lido_exit_request", "int_lido_withdrawal_queue_event",
                 "fct_lido_oracle_report"]:
        print(render(name) + ";")
    # A window that ends before an event must not include it.
    print("TRUNCATE TABLE int_lido_exit_request;")
    print(render("int_lido_exit_request", start=0, end=26645739) + ";")
    check("(SELECT count() FROM int_lido_exit_request) = 0", "exit requests outside the window were read")
    # A window that starts at an event's block must include it.
    print(render("int_lido_exit_request", start=26645740, end=26645740) + ";")
    check("(SELECT count() FROM int_lido_exit_request) = 2", "exit requests at the window start were dropped")
    print(render("int_lido_exit_request") + ";")
    # Running a window again replaces its rows instead of adding to them.
    print(render("int_lido_exit_request", task=1800000600) + ";")
    print(render("fct_lido_validator_exit") + ";")

    check(f"""(SELECT groupArray((validator_index, staking_module_id, node_operator_id, pubkey, toString(event_date_time)))
              FROM (SELECT * FROM int_lido_exit_request FINAL ORDER BY validator_index, event_block_number)) = [
        (218811, 1, 0, '{KEY_218811}', '2026-12-16 22:01:11'),
        (218811, 1, 0, '{KEY_218811}', '2026-12-17 00:44:35'),
        (218812, 1, 0, '{KEY_218812}', '2026-12-16 22:01:11'),
        (218813, 1, 0, '0x{"bb" * 48}', '2026-12-17 00:13:47')]""",
          "exit requests decoded wrongly, or read from another contract or network")

    request, finalized = log(26646553, 448), log(26642853, 340)
    claimed, redirected = log(26646369, 325), log(26646400, 9)
    check(f"""(SELECT groupArray((event_name, request_id_from, request_id_to, requestor, owner, receiver,
                                  toString(steth_amount_wei), toString(shares), toString(eth_amount_wei)))
              FROM (SELECT * FROM int_lido_withdrawal_queue_event FINAL ORDER BY event_name, request_id_from)) = [
        ('claimed', {int(claimed[5], 16)}, {int(claimed[5], 16)}, '', '0x{claimed[6][26:]}', '0x{claimed[7][26:]}',
         '0', '0', '{word(claimed[8], 0)}'),
        ('claimed', {int(redirected[5], 16)}, {int(redirected[5], 16)}, '', '0x{"ab" * 20}', '0x{"cd" * 20}',
         '0', '0', '{ETH}'),
        ('finalized', {int(finalized[5], 16)}, {int(finalized[6], 16)}, '', '', '',
         '0', '{word(finalized[8], 1)}', '{word(finalized[8], 0)}'),
        ('requested', {int(request[5], 16)}, {int(request[5], 16)}, '0x{request[6][26:]}', '0x{request[7][26:]}', '',
         '{word(request[8], 0)}', '{word(request[8], 1)}', '0')]""",
          "withdrawal queue events decoded wrongly, or read from another contract")

    distributed, rebased = log(26642853, 343)[8], log(26642853, 370)[8]
    elapsed, pre_shares, pre_ether, post_shares, post_ether, fees = (word(rebased, n) for n in range(6))
    share_rate = post_ether / post_shares
    apr = (share_rate / (pre_ether / pre_shares) - 1) * 31536000 / elapsed
    check(f"""(SELECT count() = 1 AND any(toString(report_date_time)) = '2026-12-16 12:00:11'
                AND any(time_elapsed_seconds) = {elapsed}
                AND any(toString(pre_total_pooled_ether_wei)) = '{pre_ether}' AND any(toString(pre_total_shares)) = '{pre_shares}'
                AND any(toString(post_total_pooled_ether_wei)) = '{post_ether}' AND any(toString(post_total_shares)) = '{post_shares}'
                AND any(toString(shares_minted_as_fees)) = '{fees}'
                AND any(toString(pre_cl_balance_wei)) = '{word(distributed, 0)}'
                AND any(toString(post_cl_balance_wei)) = '{word(distributed, 1)}'
                AND any(toString(withdrawals_withdrawn_wei)) = '{word(distributed, 2)}'
                AND any(toString(el_rewards_withdrawn_wei)) = '{word(distributed, 3)}'
                AND any(toString(post_buffered_ether_wei)) = '{word(distributed, 4)}'
                AND abs(any(share_rate) - {share_rate!r}) < 1e-12 AND abs(any(apr) - {apr!r}) < 1e-12
                AND any(log_index) = 370 AND any(toString(event_date_time)) = '2026-12-16 12:21:47'
              FROM fct_lido_oracle_report FINAL)""",
          "oracle report decoded wrongly")
    # Lido's API gave 2.327% for this report.
    check("(SELECT abs(any(apr) - 0.02327) < 0.00005 FROM fct_lido_oracle_report FINAL)", "APR differs from the value Lido published")

    check("""(SELECT groupArray((validator_index, status, request_count, staking_module_id, exit_type, exit_slot,
                                 request_to_exit_seconds, first_request_block_number))
              FROM (SELECT * FROM fct_lido_validator_exit FINAL ORDER BY validator_index)) = [
        (0, 'exited_without_request', 0, NULL, 'voluntary_exit', 13800000, NULL, NULL),
        (218811, 'exited_after_request', 2, 1, 'voluntary_exit', 13900000, 7152, 26645740),
        (218812, 'requested_not_exited', 1, 1, NULL, NULL, NULL, 26645740),
        (218813, 'exited_before_request', 1, 1, 'exit_request', 13850000, NULL, 26646400),
        (218814, 'consolidated_within_lido', 0, NULL, 'consolidation_source', 13870000, NULL, NULL),
        (218815, 'triggered_by_module', 0, NULL, 'exit_request', 13880000, NULL, NULL),
        (218816, 'exited_without_request', 0, NULL, 'consolidation_source', 13870001, NULL, NULL),
        (218817, 'exited_without_request', 0, NULL, 'slashed', 13890000, NULL, NULL)]""",
          "exits compared with requests wrongly")

    print("TRUNCATE TABLE int_lido_withdrawal_queue_event;")
    print(render("fct_lido_withdrawal_queue_daily") + ";")
    check("(SELECT count() FROM fct_lido_withdrawal_queue_daily) = 0", "an empty withdrawal queue wrote days")
    print("INSERT INTO int_lido_withdrawal_queue_event (updated_date_time, event_name, request_id_from, request_id_to, "
          "steth_amount_wei, shares, eth_amount_wei, event_block_number, event_date_time, transaction_hash, log_index) VALUES " +
          ", ".join(f"(now(), '{e}', {f}, {t}, {s}, {sh}, {eth}, {i}, '{d} 12:00:00', '0x{i:064x}', {i})"
                    for i, (e, f, t, s, sh, eth, d) in enumerate(QUEUE)) + ";")
    print(render("fct_lido_withdrawal_queue_daily") + ";")
    check(f"""(SELECT groupArray((toString(day_start_date), requests, toString(steth_requested_wei), finalized_requests,
                                  toString(eth_finalized_wei), claims, toString(eth_claimed_wei), last_request_id,
                                  last_finalized_request_id, unfinalized_requests, toString(unfinalized_steth_wei)))
              FROM (SELECT * FROM fct_lido_withdrawal_queue_daily FINAL ORDER BY day_start_date LIMIT 4)) = [
        ('2026-01-01', 2, '{30 * ETH}', 0, '0', 0, '0', 2, 0, 2, '{30 * ETH}'),
        ('2026-01-02', 1, '{30 * ETH}', 2, '{29 * ETH}', 0, '0', 3, 2, 1, '{30 * ETH}'),
        ('2026-01-03', 0, '0', 0, '0', 0, '0', 3, 2, 1, '{30 * ETH}'),
        ('2026-01-04', 0, '0', 1, '{30 * ETH}', 1, '{9 * ETH}', 3, 3, 0, '0')]""",
          "withdrawal queue days rolled up wrongly")
    check("""(SELECT max(day_start_date) = today() AND count() = today() - toDate('2026-01-01') + 1
                AND argMax(unfinalized_requests, day_start_date) = 0 FROM fct_lido_withdrawal_queue_daily FINAL)""",
          "withdrawal queue days stop before today")


if __name__ == "__main__":
    main()
