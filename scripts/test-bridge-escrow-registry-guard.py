"""Check that the bridge escrow, contract change and timeline models refuse to run on mainnet until
dim_bridge_contract is loaded, and run with no rows on other networks, which the registry does not list.

Run from the repository root with
python3 scripts/test-bridge-escrow-registry-guard.py | clickhouse local --multiquery
"""

import re
from pathlib import Path

MODELS = ["fct_bridge_escrow_balance_daily", "int_bridge_contract_change", "int_bridge_contract_implementation", "fct_bridge_contract_change"]


def guard(name):
    sql = Path(f"models/transformations/{name}.sql").read_text().split("---\n", 2)[2]
    statement = "\n".join(line for line in sql.split(";", 1)[0].splitlines() if not line.lstrip().startswith("--"))
    statement = re.sub(r'{{ index .dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r"\1", statement)
    match = re.fullmatch(r"\s*SELECT throwIf\((.*),\s*'[^']*'\s*\)\s*", statement, re.S)
    if not match or "dim_bridge_contract" not in match.group(1):
        raise ValueError(f"{name} does not start with a dim_bridge_contract guard")
    return match.group(1)


def on(network, condition):
    return condition.replace("{{ .env.NETWORK }}", network)


def registry():
    sql = Path("models/transformations/dim_bridge_contract.sql").read_text().split("---\n", 2)[2]
    insert = sql.split(";", 1)[0]
    insert = insert.replace("`{{ .self.database }}`.`{{ .self.table }}`", "dim_bridge_contract")
    return insert.replace("{{ .env.NETWORK }}", "mainnet").replace("{{ .task.start }}", "1800000000")


marker = "CREATE TABLE dim_bridge_contract_local ON CLUSTER '{cluster}' ("
ddl = next(t for t in (p.read_text() for p in Path("migrations").glob("*.up.sql")) if marker in t).split(marker)[1]
print(f"CREATE TABLE dim_bridge_contract ({ddl.split(') ENGINE')[0]}) ENGINE=ReplacingMergeTree(updated_date_time) ORDER BY ({ddl.split('ORDER BY (')[1].split(')')[0]});")

for name in MODELS:
    print(f"SELECT throwIf(NOT ({on('mainnet', guard(name))}), '{name} ran before the registry loaded');")
    print(f"SELECT throwIf({on('hoodi', guard(name))}, '{name} refused to run on a network the registry does not list');")
print(registry() + ";")
for name in MODELS:
    print(f"SELECT throwIf({on('mainnet', guard(name))}, '{name} refused to run with the registry loaded');")
