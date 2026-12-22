#!/usr/bin/env python3
"""Replaces SELF_TABLE with data/<network>/<SELF_TABLE>.csv next to this script.

The CSV's header names the table's columns; every value loads as written. A network without the file is
emptied, so a removed file clears its table.
"""

import base64
import os
import sys
import urllib.parse
import urllib.request
from datetime import datetime, timezone

HTTP_TIMEOUT = 300


def clickhouse(query, data=b""):
    parsed = urllib.parse.urlparse(os.environ["CLICKHOUSE_URL"])
    netloc = parsed.hostname + (f":{parsed.port}" if parsed.port else "")
    args = dict(urllib.parse.parse_qsl(parsed.query))
    args["query"] = query
    target = urllib.parse.urlunparse((parsed.scheme, netloc, parsed.path or "/", "", urllib.parse.urlencode(args), ""))
    request = urllib.request.Request(target, data=data, method="POST")
    if parsed.username:
        credentials = f"{urllib.parse.unquote(parsed.username)}:{urllib.parse.unquote(parsed.password or '')}"
        request.add_header("Authorization", "Basic " + base64.b64encode(credentials.encode()).decode())
    try:
        with urllib.request.urlopen(request, timeout=HTTP_TIMEOUT) as response:
            return response.read().decode()
    except urllib.error.HTTPError as err:
        raise RuntimeError(f"ClickHouse HTTP {err.code}: {err.read().decode()[:1000]}") from err


def main():
    database, table = os.environ["SELF_DATABASE"], os.environ["SELF_TABLE"]
    network = os.environ.get("NETWORK", database)
    task_start = int(os.environ.get("TASK_START", int(datetime.now(timezone.utc).timestamp())))
    scripts = os.environ.get("MODELS_SCRIPTS_PATH", os.path.dirname(os.path.abspath(__file__)))
    path = os.path.join(scripts, "data", network, f"{table}.csv")

    if os.path.exists(path):
        with open(path, "rb") as f:
            body = f.read()
        columns = body.split(b"\n", 1)[0].decode().strip().split(",")
        structure = ", ".join(f"`{c}` String" for c in columns)
        clickhouse(
            f"INSERT INTO `{database}`.`{table}` (updated_date_time, {', '.join(f'`{c}`' for c in columns)}) "
            f"SELECT fromUnixTimestamp({task_start}), * FROM input('{structure}') FORMAT CSVWithNames",
            body,
        )
        rows = body.rstrip(b"\n").count(b"\n")
        print(f"Loaded {rows} rows from {path}")
    else:
        print(f"No {path}, emptying {database}.{table}")

    cluster = os.environ.get("CLICKHOUSE_CLUSTER", "")
    local = f"`{database}`.`{table}{os.environ.get('CLICKHOUSE_LOCAL_SUFFIX', '') if cluster else ''}`"
    if cluster:
        clickhouse(
            f"DELETE FROM {local} ON CLUSTER '{cluster}' WHERE updated_date_time < fromUnixTimestamp({task_start}) "
            "SETTINGS lightweight_deletes_sync = 0"
        )
    else:
        clickhouse(f"DELETE FROM {local} WHERE updated_date_time < fromUnixTimestamp({task_start})")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print(f"ERROR: {e}", file=sys.stderr)
        sys.exit(1)
