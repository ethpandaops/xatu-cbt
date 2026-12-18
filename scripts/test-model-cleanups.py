"""Check that every model's cleanup DELETE, which removes earlier runs' rows ON CLUSTER without waiting,
never removes a later run's rows when it lands after that run's insert, and still removes every earlier run's rows.

Run from the repository root with
python3 scripts/test-model-cleanups.py | clickhouse local --multiquery
"""

import re
from pathlib import Path

LATER = 1800003600
EARLIER = LATER - 1
OLDER = LATER - 86400

DELETE = re.compile(r"\bDELETE\s+(?:FROM\b|WHERE\b)", re.I)
WHERE = re.compile(r'\bDELETE\s+(?:FROM\b[^;]*?\b)?WHERE\s+(.*?)\s*(?=;|\bSETTINGS\b|"|{{-?\s*(?:if|else|end)\b|$)', re.I | re.S)
START = re.compile(r"{{-?\s*\$?\.task\.start\s*-?}}|{task_start}|{before}")


def cleanups(path):
    text = path.read_text()
    wheres = WHERE.findall(text)
    if len(wheres) != len(DELETE.findall(text)):
        raise ValueError(f"{path} has a DELETE this check cannot read")
    rendered = []
    for where in wheres:
        where, runs = START.subn("{start}", where)
        if not runs or re.search(r"{(?!start})|{{", where):
            raise ValueError(f"{path} has a DELETE that this check cannot render for a run: {where}")
        rendered.append(where)
    return rendered


paths = sorted(Path("models/transformations").glob("*.sql")) + sorted(Path("models/scripts").glob("*.py"))
models = {path.stem: wheres for path in paths if (wheres := cleanups(path))}
if not models:
    raise ValueError("found no model cleanups to check")

for name, wheres in models.items():
    print(f"CREATE TABLE {name} (updated_date_time DateTime, n UInt8) ENGINE=ReplacingMergeTree(updated_date_time) ORDER BY n;")
    for where in wheres:
        print(f"TRUNCATE TABLE {name};")
        print(f"INSERT INTO {name} VALUES (fromUnixTimestamp({OLDER}), 0), (fromUnixTimestamp({EARLIER}), 1), (fromUnixTimestamp({LATER}), 2);")
        print(f"DELETE FROM {name} WHERE {where.replace('{start}', str(EARLIER))};")
        print(f"SELECT throwIf((SELECT arraySort(groupArray(n)) FROM {name}) != [1, 2], "
              f"'A late {name} cleanup must remove only rows older than its run');")
        print(f"DELETE FROM {name} WHERE {where.replace('{start}', str(LATER))};")
        print(f"SELECT throwIf((SELECT arraySort(groupArray(n)) FROM {name}) != [2], "
              f"'The {name} cleanup must remove every earlier run''s rows and nothing else');")
