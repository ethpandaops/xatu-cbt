"""Check that the OP Stack facts refuse to run on mainnet until dim_bridge_contract has their contracts,
and run on other networks, which have none. Also check that a cleanup DELETE from an earlier run of
dim_bridge_contract or the facts, landing late, never removes a later run's rows.

Run from the repository root with
python3 scripts/test-op-stack-registry-guard.py | clickhouse local --multiquery
"""

import re
from pathlib import Path

MODELS = ["fct_op_dispute_game", "fct_op_withdrawal", "fct_bridge_withdrawal_daily", "fct_verifier_call_daily"]
CLEANUPS = MODELS + ["fct_bridge_proof_daily"]


def guard(name, network="mainnet"):
    sql = Path(f"models/transformations/{name}.sql").read_text().split("---\n", 2)[2]
    statement = sql.split(";", 1)[0]
    if "throwIf(" not in statement or "dim_bridge_contract" not in statement:
        raise ValueError(f"{name} does not start with a dim_bridge_contract guard")
    statement = re.sub(r'{{ index .dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r'\1', statement)
    statement = statement.replace("{{ .env.NETWORK }}", network)
    return statement.split("SELECT throwIf(", 1)[1].rsplit(",", 1)[0]


def statements(name, start):
    sql = Path(f"models/transformations/{name}.sql").read_text().split("---\n", 2)[2]
    sql = re.sub(r"{{ if .clickhouse.cluster }}.*?{{ end }}", "", sql, flags=re.S)
    sql = sql.replace("`{{ .self.database }}`.`{{ .self.table }}`", name)
    sql = sql.replace("{{ .env.NETWORK }}", "mainnet").replace("{{ .task.start }}", str(start))
    return [part.strip() for part in sql.split(";") if part.strip()]


def registry(start=1800000000):
    return statements("dim_bridge_contract", start)[0]


def cleanup(name, start):
    return next(part for part in statements(name, start) if part.startswith("DELETE"))


marker = "CREATE TABLE dim_bridge_contract_local ON CLUSTER '{cluster}' ("
ddl = next(t for t in (p.read_text() for p in Path("migrations").glob("*.up.sql")) if marker in t).split(marker)[1]
print(f"CREATE TABLE dim_bridge_contract ({ddl.split(') ENGINE')[0]}) ENGINE=ReplacingMergeTree(updated_date_time) ORDER BY ({ddl.split('ORDER BY (')[1].split(')')[0]});")

for name in MODELS:
    print(f"SELECT throwIf(NOT ({guard(name)}), '{name} ran before the registry loaded');")
    print(f"SELECT throwIf({guard(name, 'hoodi')}, '{name} refused to run on a network without registry rows');")
print(registry() + ";")
for name in MODELS:
    print(f"SELECT throwIf({guard(name)}, '{name} refused to run with the registry loaded');")

# A run at 1800000000 loaded the registry above. A later run inserts again, and
# then the earlier run's cleanup lands. The later rows must survive it, and the
# later run's own cleanup must remove the earlier rows.
print(registry(1800003600) + ";")
print(cleanup("dim_bridge_contract", 1800000000) + ";")
print("SELECT throwIf((SELECT count() FROM dim_bridge_contract WHERE updated_date_time = fromUnixTimestamp(1800003600)) = 0, "
      "'A late cleanup removed a later run''s registry rows');")
print(cleanup("dim_bridge_contract", 1800003600) + ";")
print("SELECT throwIf((SELECT count() FROM dim_bridge_contract WHERE updated_date_time = fromUnixTimestamp(1800000000)) > 0, "
      "'The cleanup left an earlier run''s registry rows');")
for name in CLEANUPS:
    print(f"CREATE TABLE {name} (updated_date_time DateTime, n UInt8) ENGINE=ReplacingMergeTree(updated_date_time) ORDER BY n;")
    print(f"INSERT INTO {name} VALUES (fromUnixTimestamp(1800000000), 1), (fromUnixTimestamp(1800003600), 2);")
    print(cleanup(name, 1800000000) + ";")
    print(f"SELECT throwIf((SELECT count() FROM {name}) != 2, 'A late {name} cleanup removed a later run''s rows');")
