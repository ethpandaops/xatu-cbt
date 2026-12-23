"""Check that dim_block_blob_submitter never moves past a block with blobs it has not written, whichever state of the
raw tables each of its reads sees.

Cannon's insert reaches the raw shards and replicas a few seconds apart, so two reads in one run can see different
blocks. Each read of a raw table is rendered against its own state here, in every combination.

Run from the repository root with
python3 scripts/test-block-blob-submitter.py | clickhouse local --multiquery
"""

import re
from itertools import product
from pathlib import Path

NAME = "dim_block_blob_submitter"
WRITTEN = 100  # the last block already in the table
BLOBS = {101: 2, 102: 2, 103: 21, 104: 0, 105: 0, 106: 6, 107: 1}  # Cannon's next insert
STATES = {
    # One shard's rows are not in yet: three headers, and one transaction of block 106
    "partial": {103: 21, 105: 0, 106: 5, 107: 1},
    "current": BLOBS,
}
RAW = ("canonical_execution_block", "canonical_execution_transaction")

SQL = Path(f"models/transformations/{NAME}.sql").read_text().split("---\n", 2)[2]
SQL = SQL.replace("`{{ .self.database }}`.`{{ .self.table }}`", NAME)
SQL = SQL.replace("{{ .env.NETWORK }}", "test").replace("{{ .task.start }}", "1800000000")
READS = len(re.findall("|".join(rf'"{table}"' for table in RAW), SQL))


def render(states):
    """The model's insert, with its nth read of a raw table on the nth of the given states."""
    state = iter(states)

    def table(match):
        return f"{match[1]}_{next(state)}" if match[1] in RAW else match[1]

    sql = re.sub(r'{{ index \.dep "{{\w+}}" "(\w+)" "helpers" "from" }}', table, SQL)
    if "{{" in sql:
        raise ValueError(f"{NAME} has template syntax this check cannot render")
    return sql


def check(condition, message):
    print(f"SELECT throwIf(({condition}) = 0, '{message}') FORMAT Null;")


print(f"CREATE TABLE {NAME} (updated_date_time DateTime, block_number UInt64, transaction_hash String, "
      "transaction_index UInt32, address String, versioned_hashes Array(String), name String) "
      "ENGINE=ReplacingMergeTree(updated_date_time) ORDER BY (block_number, transaction_index);")
print("CREATE TABLE blob_submitter (address String, name String, meta_network_name String) "
      "ENGINE=ReplacingMergeTree ORDER BY address;")
for state, blobs in STATES.items():
    headers = ", ".join(f"({block}, {BLOBS[block]})" for block in blobs)
    transactions = ", ".join(f"({block}, {index})" for block in blobs for index in range(blobs[block]))
    print(f"CREATE TABLE canonical_execution_block_{state} ENGINE=MergeTree ORDER BY block_number AS "
          "SELECT 'test' AS meta_network_name, toUInt64(c1) AS block_number, "
          f"toNullable(toUInt64(c2 * 131072)) AS blob_gas_used FROM VALUES({headers});")
    print(f"CREATE TABLE canonical_execution_transaction_{state} ENGINE=ReplacingMergeTree "
          "ORDER BY (block_number, transaction_index) AS SELECT 'test' AS meta_network_name, "
          "toUInt64(c1) AS block_number, toUInt32(c2) AS transaction_index, toString((c1, c2)) AS transaction_hash, "
          "'0xa' AS from_address, 3 AS transaction_type, ['0x01'] AS blob_versioned_hashes "
          f"FROM VALUES({transactions});")

for states in product(STATES, repeat=READS):
    print(f"TRUNCATE TABLE {NAME};")
    print(f"INSERT INTO {NAME} VALUES (1, {WRITTEN}, '', 0, '', ['0x01'], '');")
    print(render(states).rstrip().rstrip(";") + ";")
    check("SELECT countIf(t.blobs != m.blobs) = 0 FROM (SELECT block_number, count() AS blobs "
          "FROM canonical_execution_transaction_current GROUP BY block_number) AS t LEFT JOIN (SELECT block_number, "
          f"sum(length(versioned_hashes)) AS blobs FROM {NAME} FINAL GROUP BY block_number) AS m USING block_number "
          f"WHERE block_number <= (SELECT max(block_number) FROM {NAME})",
          f"A run moved past a block it did not write in full, reading {', '.join(states)}")
    print(render(["current"] * READS).rstrip().rstrip(";") + ";")
    check(f"SELECT sum(length(versioned_hashes)) = {sum(BLOBS.values()) + 1} FROM {NAME} FINAL",
          f"The next run did not write the rest, after reading {', '.join(states)}")

# A stretch without blobs longer than a run's 1,000 blocks is crossed only once every header in it is in.
FAR = WRITTEN + 5000
for state, missing in (("gap", WRITTEN + 3000), ("whole", 0)):
    print(f"CREATE TABLE canonical_execution_block_{state} ENGINE=MergeTree ORDER BY block_number AS "
          f"SELECT 'test' AS meta_network_name, number AS block_number, "
          f"toNullable(if(number = {FAR}, toUInt64(131072), 0)) AS blob_gas_used "
          f"FROM numbers({WRITTEN + 1}, {FAR - WRITTEN}) WHERE number != {missing};")
    print(f"CREATE TABLE canonical_execution_transaction_{state} AS canonical_execution_transaction_current;")
    print(f"INSERT INTO canonical_execution_transaction_{state} "
          f"VALUES ('test', {FAR}, 0, 'far', '0xa', 3, ['0x01']);")
    print(f"TRUNCATE TABLE {NAME};")
    print(f"INSERT INTO {NAME} VALUES (1, {WRITTEN}, '', 0, '', ['0x01'], '');")
    print(render([state] * READS).rstrip().rstrip(";") + ";")
    check(f"SELECT max(block_number) = {WRITTEN if missing else FAR} FROM {NAME}",
          "A long stretch without blobs must be crossed" if not missing else
          "A missing header may still have blobs, so it must not be crossed")
print("SELECT 'blob submitter fixtures passed';")
