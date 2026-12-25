"""Run int_privacy_pool_token_flow and fct_privacy_pool_token_balance_daily over deposits and withdrawals.

The two Railgun shields and their hashes are real mainnet events with their ciphertext cut off. The rest is synthetic:
a forged Transfer, a transfer stored twice, an NFT, and a payout with no event.

Run from the repository root with
python3 scripts/test-privacy-pool-token-flow.py | clickhouse local --multiquery
"""

import re
from pathlib import Path

INT = "int_privacy_pool_token_flow"
FCT = "fct_privacy_pool_token_balance_daily"
RAILGUN = "0xfa7093cdd9ee6932b4eb2c9e1cde7ce00b1fa4b9"
TORNADO_DAI = "0x23773e65ed146a459791799d01336db287f25334"
POOL_USDT = "0xe859c0bd25f260baee534fb52e307d3b64d24572"
DAI = "0x6b175474e89094c44da98b954eedeac495271d0f"
USDC = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
USDT = "0xdac17f958d2ee523a2206206994597c13d831ec7"
WETH = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"
FORGED = "0x" + "f0" * 20
NFT = "0x" + "f1" * 20
USER = "0x" + "11" * 20
RELAYER = "0x" + "22" * 20
DEPOSIT = "0xa945e51eec50ab98c161376f0db4cf2aeba3ec92755fe2fcd388bdbbb80ff196"
WITHDRAWAL = "0xe9e508bad6d4c3227e881ca19068f099da81b5164dd6d62b2eaf1e8bc6c34931"
DEPOSITED = "0xe3b53cd1a44fbf11535e145d80b8ef1ed6d57a73bf5daa7e939b6b01657d6549"
WITHDRAWN = "0x75e161b3e824b114fc1a33274bd7091918dd4e639cede50b78b15a4eea956a21"
RAGEQUIT = "0xd2b3e868ae101106371f2bd93abc8d5a4de488b9fe47ed122c23625aa7172f13"
SHIELD_NO_FEES = "0xc3821e11e71307afd1d94a490660178ff37aefdd3c0514e5dd08937bd7024f34"
SHIELD = "0x3a5b9dc26075a3801a6ddccf95fec485bb7500a91b44cec1add984c21ee6db3b"
UNSHIELD = "0xd93cf895c7d5b2cd7dc7a098b678b3089f37d91f48d9b83a0800a91cbdf05284"
PAYOUT = 10**23


def words(*values):
    return "0x" + "".join(f"{int(v, 16) if isinstance(v, str) else v:064x}" for v in values)


def tx(n):
    return "0x" + f"{n:064x}"


def model(name, start=0, end=0):
    sql = Path(f"models/transformations/{name}.sql").read_text().split("---\n", 2)[2]
    sql = sql.split("DELETE FROM")[0]
    sql = re.sub(r'{{ index .dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r"\1", sql)
    sql = sql.replace("`{{ .self.database }}`.`{{ .self.table }}`", name)
    sql = sql.replace("{{ .env.NETWORK }}", "mainnet").replace("{{ .task.start }}", "1800000000")
    return sql.replace("{{ .bounds.start }}", str(start)).replace("{{ .bounds.end }}", str(end)).rstrip().rstrip(";") + ";"


migration = next(Path("migrations").glob("*_privacy_pool_token_flow.up.sql")).read_text()
for name in (INT, FCT):
    ddl = migration.split(f"CREATE TABLE {name}_local ON CLUSTER '{{cluster}}' (")[1]
    print(f"CREATE TABLE {name} ({ddl.split(') ENGINE')[0]}) ENGINE=ReplacingMergeTree(updated_date_time)"
          f" ORDER BY {ddl.split('ORDER BY ')[1].splitlines()[0]};")
print("""
CREATE TABLE canonical_execution_logs (
    block_number UInt64, transaction_index UInt64, transaction_hash FixedString(66), internal_index UInt32,
    log_index UInt32, address String, topic0 String, data Nullable(String), meta_network_name LowCardinality(String)
) ENGINE=ReplacingMergeTree ORDER BY (meta_network_name, block_number, transaction_hash, internal_index);
CREATE TABLE canonical_execution_erc20_transfers (
    block_number UInt64, transaction_index UInt64, transaction_hash FixedString(66), internal_index UInt32,
    log_index UInt64, erc20 String, from_address String, to_address String, value UInt256,
    meta_network_name LowCardinality(String)
) ENGINE=MergeTree ORDER BY (meta_network_name, block_number, transaction_hash, internal_index);
CREATE TABLE canonical_execution_block (
    block_number UInt64, block_date_time DateTime64(3), meta_network_name LowCardinality(String)
) ENGINE=ReplacingMergeTree ORDER BY (meta_network_name, block_number);
""")

NEW_SHIELD_TX = "0x64e485389c1b7d3a4a4005aa88d87d5df1e839a010ab38f67ba9a59762e4bb7c"
OLD_SHIELD_TX = "0xa2e49f4014cd99fe87e8ed4dea0f1a8be7f9dd2a8da9de34cb749cff442d0c3a"
NPK = "0x2ef7aaee1094697c1edbfae7e9cea5ec54b04f605ec45bb041766cfe47180538"
OLD_NPK = "0x20823b3a4824b5afc65414729ff92c3e87b5d293e812604e427b9e3bb4d42394"
OLD_WETH = 0x21393250E8490000
# block, day, transaction, events (address, topic, data), transfers (token, from, to, amount)
transactions = [
    (15000000, "2022-06-21", tx(1), [], [(WETH, USER, RAILGUN, 50), (WETH, RAILGUN, USER, 20)]),
    (16781461, "2023-03-08", OLD_SHIELD_TX,
     [(RAILGUN, SHIELD_NO_FEES, words(0, 0x1EED, 0x80, 0x140, 1, OLD_NPK, 0, WETH, 0, OLD_WETH, 0))],
     [(WETH, USER, RAILGUN, OLD_WETH)]),
    (26656607, "2026-12-18", NEW_SHIELD_TX,
     [(RAILGUN, SHIELD, words(5, 0x1E4D, 0xA0, 0x200, 0x320, 2, NPK, 0, USDC, 0, 13917889, NPK, 0, USDT, 0, 435739, 0))],
     [(USDC, USER, RAILGUN, 13917889), (USDC, USER, RELAYER, 34881), (USDT, USER, RAILGUN, 435739)]),
    (26656608, "2026-12-18", tx(2),
     [(RAILGUN, UNSHIELD, words(USER, 0, USDC, 0, 9975, 25)), (RAILGUN, UNSHIELD, words(USER, 1, NFT, 7, 1, 0))],
     [(USDC, RAILGUN, USER, 9975), (USDC, RAILGUN, RELAYER, 25), (FORGED, RAILGUN, USER, 10**9)]),
    (26656609, "2026-12-18", tx(3),
     [(TORNADO_DAI, DEPOSIT, words(1, 2)), (TORNADO_DAI, DEPOSIT, words(2, 2))],
     [(DAI, USER, TORNADO_DAI, PAYOUT), (DAI, USER, TORNADO_DAI, PAYOUT)]),
    (26656610, "2026-12-18", tx(4), [(POOL_USDT, DEPOSITED, words(1, 2, 5000, 3))], [(USDT, USER, POOL_USDT, 5000)]),
    (26663810, "2026-12-19", tx(5), [(TORNADO_DAI, WITHDRAWAL, words(USER, 9, 400))],
     [(DAI, TORNADO_DAI, USER, PAYOUT - 400), (DAI, TORNADO_DAI, RELAYER, 400)]),
    (26663811, "2026-12-19", tx(6),
     [(POOL_USDT, WITHDRAWN, words(1000, 1, 2)), (POOL_USDT, RAGEQUIT, words(1, 2, 700))],
     [(USDT, POOL_USDT, USER, 1000), (USDT, POOL_USDT, USER, 700)]),
    (26663812, "2026-12-19", tx(7), [], [(DAI, TORNADO_DAI, USER, 5 * 10**22)]),
]
for index, (block, day, transaction, events, transfers) in enumerate(transactions):
    print(f"INSERT INTO canonical_execution_block VALUES ({block}, '{day} 12:00:00', 'mainnet');")
    for i, (address, topic, data) in enumerate(events):
        print(f"INSERT INTO canonical_execution_logs VALUES"
              f" ({block}, {index}, '{transaction}', {i}, {i}, '{address}', '{topic}', '{data}', 'mainnet');")
    for i, (token, sender, recipient, amount) in enumerate(transfers, 100):
        row = f"'{token}', '{sender}', '{recipient}', {amount}, 'mainnet'"
        # Every transfer is stored twice, under another internal_index, as reprocessed blocks are.
        print(f"INSERT INTO canonical_execution_erc20_transfers VALUES"
              f" ({block}, {index}, '{transaction}', {i}, {i}, {row}), ({block}, {index}, '{transaction}', {i + 50}, {i}, {row});")

for start, end in ((15000000, 15049999), (16781000, 16790000), (26656000, 26663810), (26663811, 26670000)):
    print(model(INT, start, end))
print(model(FCT))


def check(table, columns, order, rows, message):
    expected = ", ".join(f"'{row}'" for row in rows)
    print(f"SELECT throwIf(groupArray(concatWithSeparator(' ', {columns})) != [{expected}], '{message}')"
          f" FROM (SELECT * FROM {table} FINAL ORDER BY {order}) FORMAT Null;")


def text(*values):
    return " ".join("none" if v is None else str(v) for v in values)


check(INT, "block_number, pool_address, token_address, inflow, outflow, ifNull(toString(recorded_inflow), 'none'),"
           " ifNull(toString(recorded_outflow), 'none')",
      "block_number, pool_address, token_address", [
          text(15000000, RAILGUN, WETH, 50, 20, None, None),
          text(16781461, RAILGUN, WETH, OLD_WETH, 0, OLD_WETH, 0),
          text(26656607, RAILGUN, USDC, 13917889, 0, 13917889, 0),
          text(26656607, RAILGUN, USDT, 435739, 0, 435739, 0),
          text(26656608, RAILGUN, USDC, 0, 10000, 0, 10000),
          text(26656608, RAILGUN, FORGED, 0, 10**9, 0, 0),
          text(26656609, TORNADO_DAI, DAI, 2 * PAYOUT, 0, 2 * PAYOUT, 0),
          text(26656610, POOL_USDT, USDT, 5000, 0, 5000, 0),
          text(26663810, TORNADO_DAI, DAI, 0, PAYOUT, 0, PAYOUT),
          text(26663811, POOL_USDT, USDT, 0, 1700, 0, 1700),
          text(26663812, TORNADO_DAI, DAI, 0, 5 * 10**22, 0, 0),
      ], f"{INT}: wrong rows")
check(FCT, "day_start_date, pool_address, token_address, balance, inflow, outflow, unexplained_outflow,"
           " unexplained_transaction_count, transaction_count", "day_start_date, pool_address, token_address", [
          text("2022-06-21", RAILGUN, WETH, 30, 50, 20, 0, 0, 1),
          text("2023-03-08", RAILGUN, WETH, 30 + OLD_WETH, OLD_WETH, 0, 0, 0, 1),
          text("2026-12-18", TORNADO_DAI, DAI, 2 * PAYOUT, 2 * PAYOUT, 0, 0, 0, 1),
          text("2026-12-18", POOL_USDT, USDT, 5000, 5000, 0, 0, 0, 1),
          text("2026-12-18", RAILGUN, USDC, 13907889, 13917889, 10000, 0, 0, 2),
          text("2026-12-18", RAILGUN, USDT, 435739, 435739, 0, 0, 0, 1),
          text("2026-12-19", TORNADO_DAI, DAI, 5 * 10**22, 0, 15 * 10**22, 5 * 10**22, 1, 2),
          text("2026-12-19", POOL_USDT, USDT, 3300, 0, 1700, 0, 0, 1),
      ], f"{FCT}: wrong rows")
