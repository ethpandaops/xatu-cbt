"""Check int_bridge_contract_change on executor role changes of Arbitrum One's and Robinhood Chain's UpgradeExecutors.

The fixtures are those blocks' logs, copied from canonical_execution_logs, with one copy of a log under another
internal_index and a matching log from an address outside the registry.

Run from the repository root with
python3 scripts/test-bridge-contract-change.py | clickhouse local --multiquery
"""

import re
from pathlib import Path

FIXTURES = Path("tests/mainnet/fixtures/bridge_contract_change")
EXECUTOR_ROLE = "0xd8aa0f3194971a2a116679f7c2090f6939c8d4e01a2a8d7e41d55e5351469e63"


def body(path):
    return Path(path).read_text().split("---\n", 2)[2]


def table(name):
    marker = f"CREATE TABLE {name}_local ON CLUSTER '{{cluster}}' ("
    ddl = next(t for t in (p.read_text() for p in Path("migrations").glob("*.up.sql")) if marker in t).split(marker)[1]
    columns = ddl.split(") ENGINE")[0]
    order = ddl.split("ORDER BY (")[1].split(")")[0]
    return f"CREATE TABLE {name} ({columns}) ENGINE=ReplacingMergeTree(updated_date_time) ORDER BY ({order});"


def render(name, start, end):
    sql = body(f"models/transformations/{name}.sql")
    sql = re.sub(r"\{\{ if \.clickhouse\.cluster \}\}.*?\{\{ end \}\}", "", sql, flags=re.S)
    sql = re.sub(r'{{ index .dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r"\1", sql)
    sql = sql.replace("`{{ .self.database }}`.`{{ .self.table }}`", name)
    sql = sql.replace("{{ .env.NETWORK }}", "mainnet").replace("{{ .task.start }}", "1800000000")
    sql = sql.replace("{{ .bounds.start }}", str(start)).replace("{{ .bounds.end }}", str(end))
    if "{{" in sql:
        raise ValueError(f"{name} has template left: {re.findall(r'{{.*?}}', sql)}")
    return [s.strip() for s in sql.split(";") if s.strip() and not all(l.lstrip().startswith("--") for l in s.strip().splitlines())]


print(
    "CREATE TABLE canonical_execution_logs (block_number UInt64, transaction_index UInt64, transaction_hash FixedString(66), "
    "internal_index UInt32, log_index UInt32, address String, topic0 String, topic1 Nullable(String), topic2 Nullable(String), "
    "topic3 Nullable(String), data Nullable(String), meta_network_name LowCardinality(String)) ENGINE=Memory;"
)
print("CREATE TABLE canonical_execution_block (block_number UInt64, block_date_time DateTime64(3), meta_network_name LowCardinality(String)) ENGINE=Memory;")
for name in ("canonical_execution_logs", "canonical_execution_block"):
    print(f"INSERT INTO {name} FROM INFILE '{FIXTURES / (name + '.tsv')}' FORMAT TSV;")
print(table("dim_bridge_contract"))
print(table("int_bridge_contract_change"))
print(render("dim_bridge_contract", 0, 0)[0] + ";")
for statement in render("int_bridge_contract_change", 18159000, 25497999):
    print(statement + ";")

checks = {
    "six role changes, one per log": "count() = 6 AND uniqExact(block_number, transaction_hash, log_index) = 6",
    "all are executor role changes": f"countIf(change_type = 'role' AND topic1 = '{EXECUTOR_ROLE}' AND role = 'upgrade_executor') = 6",
    "Arbitrum One swapped its executor at 18,159,043": (
        "countIf(chain = 'arbitrum_one' AND block_number = 18159043 AND event_name = 'role_revoked' "
        "AND previous_address = '0x3666a60ff589873ced457a9a8a0aa6f83d708767' AND new_address = '') = 1 "
        "AND countIf(chain = 'arbitrum_one' AND block_number = 18159043 AND event_name = 'role_granted' "
        "AND new_address = '0xf06e95ef589d9c38af242a8aaee8375f14023f85' AND previous_address = '') = 1"
    ),
    "Robinhood Chain revoked, granted twice, then revoked": (
        "countIf(chain = 'robinhood_chain' AND block_number = 25303532 AND event_name = 'role_revoked' "
        "AND previous_address = '0xc8451c5de260e7ea1b879e7994967077e71230ca') = 1 "
        "AND countIf(chain = 'robinhood_chain' AND block_number = 25496661 AND event_name = 'role_granted' "
        "AND new_address IN ('0x7ae50886c7ea0394613aa7dcc287a5c9650784b6', '0xe1e825d15192457d05a251715c3e2cab0f8cf465')) = 2 "
        "AND countIf(chain = 'robinhood_chain' AND block_number = 25497203 AND event_name = 'role_revoked' "
        "AND previous_address = '0x1f3bdec08a161ca9e5480fef33a3b2278c2931c5') = 1"
    ),
    "block times come from the block table": "countIf(block_number = 25497203 AND block_date_time = toDateTime('2026-07-09 19:45:35')) = 1",
}
for name, condition in checks.items():
    print(f"SELECT throwIf(NOT ({condition}), 'int_bridge_contract_change: {name}') FROM int_bridge_contract_change FINAL;")
