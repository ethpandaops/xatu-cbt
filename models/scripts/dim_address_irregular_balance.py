#!/usr/bin/env python3
"""Loads balances the chain set without a transaction (--dry-run prints rows).

GENESIS_ALLOC_URL: a genesis file, whose alloc gives each address's balance at block 0.
DAO_FORK_BLOCK and DAO_DRAIN_LIST_URL: mainnet's DAO fork block and go-ethereum's params/dao.go, whose DAODrainList
names the accounts the fork emptied.
"""

import base64
import json
import os
import re
import sys
import urllib.parse
import urllib.request
from datetime import datetime, timezone

HTTP_TIMEOUT = 120
USER_AGENT = "xatu-cbt-dim-address-irregular-balance"


def clickhouse(url, query, data):
    parsed = urllib.parse.urlparse(url)
    netloc = parsed.hostname + (f":{parsed.port}" if parsed.port else "")
    params = dict(urllib.parse.parse_qsl(parsed.query))
    params["query"] = query
    target = urllib.parse.urlunparse((parsed.scheme, netloc, parsed.path or "/", "", urllib.parse.urlencode(params), ""))
    req = urllib.request.Request(target, data=data.encode(), method="POST")
    if parsed.username:
        credentials = f"{urllib.parse.unquote(parsed.username)}:{urllib.parse.unquote(parsed.password or '')}"
        req.add_header("Authorization", "Basic " + base64.b64encode(credentials.encode()).decode())
    urllib.request.urlopen(req, timeout=300).read()


def fetch(source):
    request = urllib.request.Request(source, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(request, timeout=HTTP_TIMEOUT) as response:
        return response.read().decode()


def wei(value):
    text = str(value).strip().lower()
    return int(text, 16) if text.startswith("0x") else int(text)


def normalise(address):
    address = address.lower()
    return address if address.startswith("0x") else "0x" + address


def genesis_rows(source):
    rows = []
    for address, account in json.loads(fetch(source))["alloc"].items():
        balance = wei(account.get("balance", "0"))
        if balance:
            rows.append((normalise(address), 0, balance, "genesis"))
    if not rows:
        raise ValueError(f"{source} allocates no balances")
    return rows


def dao_rows(source, fork_block):
    text = fetch(source)
    start = text.index("func DAODrainList()")
    body = text[start:text.index("\n}", start)]
    addresses = sorted(set(re.findall(r"0x[0-9a-fA-F]{40}", body)))
    if not addresses:
        raise ValueError(f"{source} has no DAODrainList addresses")
    return [(normalise(a), fork_block, 0, "dao_fork") for a in addresses]


def main():
    rows = []
    if os.environ.get("GENESIS_ALLOC_URL"):
        rows += genesis_rows(os.environ["GENESIS_ALLOC_URL"])
    if os.environ.get("DAO_DRAIN_LIST_URL") and os.environ.get("DAO_FORK_BLOCK"):
        rows += dao_rows(os.environ["DAO_DRAIN_LIST_URL"], int(os.environ["DAO_FORK_BLOCK"]))
    if not rows:
        print("Neither GENESIS_ALLOC_URL nor DAO_DRAIN_LIST_URL with DAO_FORK_BLOCK is set, nothing to load")
        return

    task_start = datetime.fromtimestamp(int(os.environ.get("TASK_START", datetime.now(timezone.utc).timestamp())), timezone.utc)
    updated = task_start.strftime("%Y-%m-%d %H:%M:%S")
    records = [
        {"updated_date_time": updated, "address": a, "block_number": b, "balance": str(v), "cause": c}
        for a, b, v, c in rows
    ]
    if "--dry-run" in sys.argv:
        for record in records:
            print(json.dumps(record))
        return

    url, database, table = os.environ["CLICKHOUSE_URL"], os.environ["SELF_DATABASE"], os.environ["SELF_TABLE"]
    clickhouse(url, f"INSERT INTO `{database}`.`{table}` FORMAT JSONEachRow", "\n".join(json.dumps(r) for r in records))
    for cause in sorted({r[3] for r in rows}):
        picked = [r for r in rows if r[3] == cause]
        print(f"Inserted {len(picked)} {cause} balances totalling {sum(r[2] for r in picked) / 1e18:.6f} ETH into {database}.{table}")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print(f"ERROR: {e}", file=sys.stderr)
        sys.exit(1)
