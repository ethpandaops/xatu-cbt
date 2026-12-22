"""Check fct_bridge_escrow_balance_daily on three synthetic days, processed in one run, in three runs and in five.

The fixture has two balance diffs for one contract in one transaction, stored in reverse order, a balance diff and
a transfer stored twice under another internal_index, a contract whose custody ends mid-way, a token sent to itself,
and an EIP-7708 ETH transfer log, which must not count as a token.

Run from the repository root with
python3 scripts/test-bridge-escrow-balance.py | clickhouse local --multiquery
"""

import re
from pathlib import Path

MODEL = "fct_bridge_escrow_balance_daily"
ETH_A = "0x00000000000000000000000000000000000000aa"
ETH_R = "0x00000000000000000000000000000000000000bb"
TOKENS = "0x00000000000000000000000000000000000000cc"
OTHER = "0x00000000000000000000000000000000000000ee"
TOKEN_X = "0x0000000000000000000000000000000000000001"
TOKEN_Y = "0x0000000000000000000000000000000000000002"
TOKEN_Z = "0x0000000000000000000000000000000000000003"
SYSTEM = "0xfffffffffffffffffffffffffffffffffffffffe"


def table(name):
    marker = f"CREATE TABLE {name}_local ON CLUSTER '{{cluster}}' ("
    ddl = next(t for t in (p.read_text() for p in Path("migrations").glob("*.up.sql")) if marker in t).split(marker)[1]
    columns = ddl.split(") ENGINE")[0]
    order = ddl.split("ORDER BY (")[1].split(")")[0]
    return f"CREATE TABLE {name} ({columns}) ENGINE=ReplacingMergeTree(updated_date_time) ORDER BY ({order});"


def render(start, end, task_start):
    sql = Path(f"models/transformations/{MODEL}.sql").read_text().split("---\n", 2)[2]
    sql = re.sub(r'{{ index .dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r"\1", sql)
    sql = sql.replace("`{{ .self.database }}`.`{{ .self.table }}`", MODEL)
    sql = sql.replace("{{ .env.NETWORK }}", "mainnet").replace("{{ .task.start }}", str(task_start))
    sql = sql.replace("{{ .bounds.start }}", str(start)).replace("{{ .bounds.end }}", str(end))
    if "{{" in sql:
        raise ValueError(f"{MODEL} has template left: {re.findall(r'{{.*?}}', sql)}")
    statements = [s.strip() for s in sql.split(";")]
    return [s for s in statements if s and not all(line.lstrip().startswith("--") for line in s.splitlines())]


print(
    "CREATE TABLE canonical_execution_balance_diffs (block_number UInt64, transaction_index UInt64, "
    "transaction_hash FixedString(66), internal_index UInt32, address String, from_value UInt256, to_value UInt256, "
    "meta_network_name LowCardinality(String)) ENGINE=Memory;"
)
print(
    "CREATE TABLE canonical_execution_erc20_transfers (block_number UInt64, transaction_index UInt64, "
    "transaction_hash FixedString(66), internal_index UInt32, log_index UInt64, erc20 String, from_address String, "
    "to_address String, value UInt256, meta_network_name LowCardinality(String)) ENGINE=Memory;"
)
for name in ("int_execution_block_by_date", "dim_bridge_contract", MODEL):
    print(table(name))


def tx(n):
    return "0x" + f"{n:064x}"


print(f"""INSERT INTO canonical_execution_balance_diffs VALUES
    (3, 0, '{tx(3)}', 1, '{ETH_A}', 0, 100, 'mainnet'),
    (3, 0, '{tx(3)}', 4, '{ETH_A}', 0, 100, 'mainnet'),
    (12, 0, '{tx(12)}', 2, '{ETH_A}', 150, 130, 'mainnet'),
    (12, 0, '{tx(12)}', 1, '{ETH_A}', 100, 150, 'mainnet'),
    (5, 0, '{tx(5)}', 1, '{ETH_R}', 0, 50, 'mainnet'),
    (25, 0, '{tx(25)}', 1, '{ETH_R}', 50, 0, 'mainnet'),
    (30, 0, '{tx(30)}', 1, '{OTHER}', 0, 1, 'mainnet');""")
print(f"""INSERT INTO canonical_execution_erc20_transfers VALUES
    (2, 0, '{tx(2)}', 1, 0, '{TOKEN_X}', '{OTHER}', '{TOKENS}', 40, 'mainnet'),
    (14, 0, '{tx(14)}', 1, 3, '{TOKEN_X}', '{TOKENS}', '{OTHER}', 15, 'mainnet'),
    (14, 0, '{tx(14)}', 7, 3, '{TOKEN_X}', '{TOKENS}', '{OTHER}', 15, 'mainnet'),
    (22, 0, '{tx(22)}', 1, 0, '{TOKEN_X}', '{TOKENS}', '{TOKENS}', 5, 'mainnet'),
    (8, 0, '{tx(8)}', 1, 0, '{TOKEN_Y}', '{OTHER}', '{TOKENS}', 10, 'mainnet'),
    (9, 0, '{tx(9)}', 1, 0, '{TOKEN_Y}', '{TOKENS}', '{OTHER}', 10, 'mainnet'),
    (26, 0, '{tx(26)}', 1, 0, '{SYSTEM}', '{SYSTEM}', '{TOKENS}', 999, 'mainnet'),
    (28, 0, '{tx(28)}', 1, 0, '{TOKEN_Z}', '{OTHER}', '{TOKENS}', 7, 'mainnet'),
    (30, 0, '{tx(30)}', 1, 0, '{TOKEN_Z}', '{OTHER}', '{OTHER}', 7, 'mainnet');""")
print(
    "INSERT INTO int_execution_block_by_date (updated_date_time, block_date_time, block_number) "
    "SELECT now(), toDateTime64('2026-01-01 00:00:00', 3) + toIntervalHour(intDiv(number - 1, 10) * 24 + (number - 1) % 10), number "
    "FROM numbers(1, 30);"
)
print(f"""INSERT INTO dim_bridge_contract VALUES
    (now(), 'chain_a', 'arbitrum', 'bridge', '{ETH_A}', 1, NULL, true, false, [], 'A'),
    (now(), 'chain_r', 'arbitrum', 'bridge', '{ETH_R}', 1, 15, true, false, [], 'R'),
    (now(), 'chain_t', 'arbitrum', 'erc20_gateway', '{TOKENS}', 1, NULL, false, true, ['x'], 'T');""")

EXPECTED = [
    ("2026-01-01", ETH_A, "", 100, 100, 0, 1, 1),
    ("2026-01-01", ETH_R, "", 50, 50, 0, 1, 1),
    ("2026-01-01", TOKENS, TOKEN_X, 40, 40, 0, 1, 1),
    ("2026-01-01", TOKENS, TOKEN_Y, 0, 10, 10, 2, 1),
    ("2026-01-02", ETH_A, "", 130, 30, 0, 1, 1),
    ("2026-01-02", ETH_R, "", 50, 0, 0, 0, 0),
    ("2026-01-02", TOKENS, TOKEN_X, 25, 0, 15, 1, 1),
    ("2026-01-03", ETH_A, "", 130, 0, 0, 0, 1),
    ("2026-01-03", ETH_R, "", 0, 0, 50, 1, 0),
    ("2026-01-03", TOKENS, TOKEN_X, 25, 5, 5, 2, 1),
    ("2026-01-03", TOKENS, TOKEN_Z, 7, 7, 0, 1, 1),
]
expected = ", ".join(
    f"(toDate('{day}'), '{address}', '{token}', toInt256({balance}), toUInt256({inflow}), toUInt256({outflow}), toUInt32({count}), {bool(custody)})"
    for day, address, token, balance, inflow, outflow, count, custody in EXPECTED
)
actual = (
    f"SELECT groupArray((day_start_date, address, token_address, balance, inflow, outflow, transfer_count, is_custody)) "
    f"FROM (SELECT * FROM {MODEL} FINAL ORDER BY day_start_date, address, token_address)"
)

for runs in ([(1, 30)], [(1, 13), (14, 22), (23, 30)], [(1, 5), (6, 10), (11, 11), (12, 25), (26, 30)]):
    print(f"TRUNCATE TABLE {MODEL};")
    for i, (start, end) in enumerate(runs):
        for statement in render(start, end, 1800000000 + i):
            print(statement + ";")
    print(f"SELECT throwIf(({actual}) != [{expected}], '{MODEL}: wrong rows after runs {runs}');")
