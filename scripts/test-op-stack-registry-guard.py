"""Check that the OP Stack facts refuse to run on mainnet until dim_bridge_contract has their contracts,
and run on other networks, which have none.

Run from the repository root with
python3 scripts/test-op-stack-registry-guard.py | clickhouse local --multiquery
"""

import re
from pathlib import Path

MODELS = ["fct_op_dispute_game", "fct_op_withdrawal"]


def guard(name, network="mainnet"):
    sql = Path(f"models/transformations/{name}.sql").read_text().split("---\n", 2)[2]
    statement = sql.split(";", 1)[0]
    if "throwIf(" not in statement or "dim_bridge_contract" not in statement:
        raise ValueError(f"{name} does not start with a dim_bridge_contract guard")
    statement = re.sub(r'{{ index .dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r'\1', statement)
    statement = statement.replace("{{ .env.NETWORK }}", network)
    return statement.split("SELECT throwIf(", 1)[1].rsplit(",", 1)[0]


def registry():
    sql = Path("models/transformations/dim_bridge_contract.sql").read_text().split("---\n", 2)[2]
    insert = sql.split(";", 1)[0]
    insert = insert.replace("`{{ .self.database }}`.`{{ .self.table }}`", "dim_bridge_contract")
    return insert.replace("{{ .env.NETWORK }}", "mainnet").replace("{{ .task.start }}", "1800000000")


marker = "CREATE TABLE dim_bridge_contract_local ON CLUSTER '{cluster}' ("
ddl = next(t for t in (p.read_text() for p in Path("migrations").glob("*.up.sql")) if marker in t).split(marker)[1]
print(f"CREATE TABLE dim_bridge_contract ({ddl.split(') ENGINE')[0]}) ENGINE=ReplacingMergeTree(updated_date_time) ORDER BY ({ddl.split('ORDER BY (')[1].split(')')[0]});")

for name in MODELS:
    print(f"SELECT throwIf(NOT ({guard(name)}), '{name} ran before the registry loaded');")
    print(f"SELECT throwIf({guard(name, 'hoodi')}, '{name} refused to run on a network without registry rows');")
print(registry() + ";")
for name in MODELS:
    print(f"SELECT throwIf({guard(name)}, '{name} refused to run with the registry loaded');")
