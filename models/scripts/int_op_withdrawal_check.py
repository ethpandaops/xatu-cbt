#!/usr/bin/env python3
"""Reads OP Mainnet's L2ToL1MessagePasser.sentMessages for each withdrawal proven on L1.

Endpoints come from OP_MAINNET_RPC_URLS (comma separated, primary first); the model skips when it is unset.
`--dry-run HASH...` reads the given hashes and prints the rows without ClickHouse.
"""

import base64
import http.client
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime

CHAIN = "op_mainnet"
PORTAL = "0xbeb5fc579115071764c7423a4f12edde41f106ed"
CHAIN_ID = 10
RPC_URLS_ENV = "OP_MAINNET_RPC_URLS"
MESSAGE_PASSER = "0x4200000000000000000000000000000000000016"
SENT_MESSAGES_SELECTOR = "0x82e3702d"
BOOL_RESULT = re.compile(r"0x0{63}[01]")

BATCH_SIZE = 300
INSERT_EVERY = 50
RUN_SECONDS = 240
RECHECK_AFTER_HOURS = 1
# A proof matures after 7 days and a dispute game's clock runs 3.5 days, so by 14 days after its last proof a
# withdrawal has finalized or lost its game and a "not sent" answer is not read again.
RECHECK_WINDOW_DAYS = 14

CALL_INTERVAL_SECONDS = 0.3
MAX_CALL_INTERVAL_SECONDS = 5
HTTP_TIMEOUT_SECONDS = 10
MAX_RESPONSE_BYTES = 1 << 20
BACKOFF_START_SECONDS = 5
BACKOFF_MAX_SECONDS = 300
MAX_WAIT_SECONDS = 30
USER_AGENT = "xatu-cbt-int-op-withdrawal-check (+https://github.com/ethpandaops/xatu-cbt)"


class RpcError(Exception):
    def __init__(self, message, throttled=False):
        super().__init__(message)
        self.throttled = throttled


class Endpoint:
    """One JSON-RPC endpoint with its backoff state and the finalized L2 block it reported this run."""

    interval = CALL_INTERVAL_SECONDS
    last_call = 0.0

    def __init__(self, url, host):
        self.url = url
        self.host = host
        self.blocked_until = 0.0
        self.backoff = BACKOFF_START_SECONDS
        self.finalized_block = None

    def call(self, method, params):
        wait = Endpoint.last_call + Endpoint.interval - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        Endpoint.last_call = time.monotonic()
        body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
        req = urllib.request.Request(
            self.url,
            data=body,
            method="POST",
            headers={"Content-Type": "application/json", "User-Agent": USER_AGENT},
        )
        deadline = time.monotonic() + HTTP_TIMEOUT_SECONDS
        try:
            with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT_SECONDS) as resp:
                raw = b""
                while chunk := resp.read1(65536):
                    raw += chunk
                    if time.monotonic() > deadline or len(raw) > MAX_RESPONSE_BYTES:
                        raise RpcError("response too slow or too large")
            reply = json.loads(raw)
        except urllib.error.HTTPError as e:
            raise RpcError(f"HTTP {e.code}", throttled=e.code in (403, 429)) from e
        except urllib.error.URLError as e:
            raise RpcError(str(e.reason)) from e
        except (OSError, ValueError, http.client.HTTPException) as e:
            raise RpcError(type(e).__name__) from e
        if not isinstance(reply, dict) or reply.get("error") or reply.get("result") is None:
            error = reply.get("error") if isinstance(reply, dict) else reply
            raise RpcError(f"rpc error: {json.dumps(error)[:200]}")
        return reply["result"]

    def sent_message(self, withdrawal_hash):
        """Returns sentMessages(withdrawal_hash) at the finalized tag. The first read checks the chain ID and notes
        the finalized block."""
        if self.finalized_block is None:
            chain_id = self.call("eth_chainId", [])
            if not isinstance(chain_id, str) or int(chain_id, 16) != CHAIN_ID:
                raise RpcError(f"chain ID {str(chain_id)[:20]}, not {CHAIN_ID}")
            block = self.call("eth_getBlockByNumber", ["finalized", False])
            self.finalized_block = int(block["number"], 16)
        data = SENT_MESSAGES_SELECTOR + withdrawal_hash[2:]
        result = self.call("eth_call", [{"to": MESSAGE_PASSER, "data": data}, "finalized"])
        if not isinstance(result, str) or not BOOL_RESULT.fullmatch(result):
            raise RpcError(f"unexpected result {str(result)[:80]}")
        return result.endswith("1")

    def failed(self, error):
        self.blocked_until = time.monotonic() + self.backoff
        self.backoff = min(self.backoff * 2, BACKOFF_MAX_SECONDS)
        if error.throttled:
            Endpoint.interval = min(Endpoint.interval * 2, MAX_CALL_INTERVAL_SECONDS)

    def answered(self):
        self.backoff = BACKOFF_START_SECONDS


def endpoints_from_env():
    """Returns one Endpoint per distinct host in RPC_URLS_ENV, skipping malformed entries without printing them."""
    endpoints = {}
    for position, url in enumerate((u.strip() for u in os.environ.get(RPC_URLS_ENV, "").split(",")), start=1):
        if not url:
            continue
        parsed = urllib.parse.urlparse(url)
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            print(f"Ignoring entry {position} of {RPC_URLS_ENV}: not an http(s) URL")
            continue
        endpoints.setdefault(parsed.hostname, Endpoint(url, parsed.hostname))
    return list(endpoints.values())


def read(endpoints, withdrawal_hash):
    """Returns (sent, endpoints that answered, error): True from any endpoint, False once two endpoints agree,
    None otherwise. Returns None instead when every endpoint is backing off, so the run stops."""
    now = time.monotonic()
    ordered = sorted(endpoints, key=lambda ep: ep.blocked_until > now)
    if all(ep.blocked_until - now > MAX_WAIT_SECONDS for ep in ordered):
        return None
    not_sent, errors = [], []
    for ep in ordered:
        wait = ep.blocked_until - time.monotonic()
        if wait > MAX_WAIT_SECONDS:
            errors.append(f"{ep.host}: backing off")
            continue
        if wait > 0:
            time.sleep(wait)
        try:
            sent = ep.sent_message(withdrawal_hash)
        except (KeyError, TypeError, ValueError) as e:
            error = RpcError(f"malformed reply ({type(e).__name__})")
            ep.failed(error)
            errors.append(f"{ep.host}: {error}")
            continue
        except RpcError as e:
            ep.failed(e)
            errors.append(f"{ep.host}: {e}")
            continue
        ep.answered()
        if sent:
            return True, [ep], ""
        not_sent.append(ep)
        if len(not_sent) == 2:
            return False, not_sent, ""
    if not_sent:
        errors.insert(0, f"not confirmed: only {not_sent[0].host} returned false")
    return None, not_sent, "; ".join(errors)


def row(task_start, withdrawal_hash, sent, answered, error):
    return {
        "updated_date_time": task_start,
        "chain": CHAIN,
        "withdrawal_hash": withdrawal_hash,
        "checked_date_time": int(time.time()),
        "sent": sent,
        "rpc_endpoint": ",".join(ep.host for ep in answered) if sent is not None else "",
        "l2_block_number": min(ep.finalized_block for ep in answered) if sent is not None else None,
        "error": error,
    }


def clickhouse(url, query, data=None):
    """Runs a query over the ClickHouse HTTP interface, sending `data` as the request body after the query."""
    parsed = urllib.parse.urlparse(url)
    netloc = parsed.hostname + (f":{parsed.port}" if parsed.port else "")
    params = dict(urllib.parse.parse_qsl(parsed.query))
    body = query.encode()
    if data is not None:
        params["query"] = query
        body = data.encode()
    target = urllib.parse.urlunparse((parsed.scheme, netloc, parsed.path or "/", "", urllib.parse.urlencode(params), ""))
    req = urllib.request.Request(target, data=body, method="POST")
    if parsed.username:
        credentials = f"{urllib.parse.unquote(parsed.username)}:{urllib.parse.unquote(parsed.password or '')}"
        req.add_header("Authorization", "Basic " + base64.b64encode(credentials.encode()).decode())
    return urllib.request.urlopen(req, timeout=300).read().decode()


def pending_hashes(url, database, table):
    """Proven hashes without a true answer that were never read, or were last read over an hour ago and have no
    answer or a false answer within 14 days of their last proof. Newest proofs first."""
    out = clickhouse(
        url,
        f"""
        SELECT p.withdrawal_hash
        FROM (
            SELECT withdrawal_hash, max(block_number) AS last_proof_block, max(block_date_time) AS last_proven_at
            FROM `{database}`.int_op_withdrawal_proof FINAL
            WHERE portal = '{PORTAL}'
            GROUP BY withdrawal_hash
        ) AS p
        GLOBAL LEFT JOIN (
            SELECT
                withdrawal_hash,
                count() AS reads,
                max(ifNull(sent, false)) AS ever_sent,
                max(checked_date_time) AS last_checked,
                argMax(isNull(sent), checked_date_time) AS last_unanswered
            FROM `{database}`.`{table}`
            WHERE chain = '{CHAIN}'
            GROUP BY withdrawal_hash
        ) AS c ON p.withdrawal_hash = c.withdrawal_hash
        WHERE c.reads = 0
            OR (
                NOT c.ever_sent
                AND c.last_checked < now() - INTERVAL {RECHECK_AFTER_HOURS} HOUR
                AND (c.last_unanswered OR p.last_proven_at >= now() - INTERVAL {RECHECK_WINDOW_DAYS} DAY)
            )
        ORDER BY p.last_proof_block DESC
        LIMIT {BATCH_SIZE}
        SETTINGS join_use_nulls = 0
        FORMAT JSONCompact
        """,
    )
    return [r[0] for r in json.loads(out).get("data", [])] if out.strip() else []


def main():
    dry_run = "--dry-run" in sys.argv
    task_start = int(os.environ.get("TASK_START", int(datetime.now().timestamp())))
    endpoints = endpoints_from_env()
    if not endpoints:
        print(f"Skipping: {RPC_URLS_ENV} not set")
        return 0
    print(f"Endpoints: {', '.join(ep.host for ep in endpoints)}")
    if len(endpoints) < 2:
        print(f"Only one host in {RPC_URLS_ENV}, so no false answer can be confirmed")

    if dry_run:
        hashes = [a.lower() for a in sys.argv[1:] if a != "--dry-run"]
    else:
        url, database, table = os.environ["CLICKHOUSE_URL"], os.environ["SELF_DATABASE"], os.environ["SELF_TABLE"]
        hashes = pending_hashes(url, database, table)
    print(f"Reading {len(hashes)} withdrawal hashes")

    def insert(rows):
        if dry_run:
            for r in rows:
                print(json.dumps(r))
        elif rows:
            clickhouse(url, f"INSERT INTO `{database}`.`{table}` FORMAT JSONEachRow", "\n".join(json.dumps(r) for r in rows))

    deadline = time.monotonic() + RUN_SECONDS
    pending, counts = [], {True: 0, False: 0, None: 0}
    for withdrawal_hash in hashes:
        if time.monotonic() > deadline:
            print(f"Stopping after {RUN_SECONDS}s; the rest wait for the next run")
            break
        answer = read(endpoints, withdrawal_hash)
        if answer is None:
            print("Every endpoint is backing off; stopping until the next run")
            break
        pending.append(row(task_start, withdrawal_hash, *answer))
        counts[answer[0]] += 1
        if answer[0] is not True:
            print(f"  {withdrawal_hash}: sent={answer[0]} {answer[2]}")
        if len(pending) >= INSERT_EVERY:
            insert(pending)
            pending = []
    insert(pending)

    print(f"Read {sum(counts.values())}: {counts[True]} sent, {counts[False]} not sent, {counts[None]} unconfirmed")
    if hashes and counts[True] + counts[False] == 0:
        print("ERROR: no endpoint answered", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
