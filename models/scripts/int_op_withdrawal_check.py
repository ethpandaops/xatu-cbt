#!/usr/bin/env python3
"""Asks each L2 whether it sent the withdrawals proven, or on Scroll already paid, on L1.

OP Stack chains and Mantle answer through L2ToL1MessagePasser.sentMessages, and Scroll through
L2ScrollMessenger.messageSendTimestamp, which is zero for a message it never sent.
A chain's endpoints come from its variable in CHAINS (comma separated, primary first); a chain without one is skipped.
A withdrawal is sent before it is proven, so "not sent" only counts from an endpoint whose finalized block is newer than
the first proof. `--dry-run CHAIN HASH...` reads the given hashes on one chain and prints the rows without ClickHouse.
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
from typing import NamedTuple


BOOLEAN = re.compile(r"0x0{63}[01]")
# Zero, or a Unix time in seconds since 2021.
TIMESTAMP = re.compile(r"0x0{56}(0{8}|[6-9a-f][0-9a-f]{7})")


class Chain(NamedTuple):
    name: str
    chain_id: int
    rpc_urls_env: str
    contract: str
    selector: str
    answer: re.Pattern
    withdrawals: str
    """Subquery of the chain's withdrawals on L1: withdrawal_hash, block_number and block_date_time."""


def op_stack(name, portal, chain_id, rpc_urls_env):
    return Chain(
        name,
        chain_id,
        rpc_urls_env,
        contract="0x4200000000000000000000000000000000000016",
        selector="0x82e3702d",
        answer=BOOLEAN,
        withdrawals="SELECT withdrawal_hash, block_number, block_date_time FROM `{database}`.int_op_withdrawal_proof FINAL "
        f"WHERE portal = '{portal}'",
    )


CHAINS = [
    op_stack("op_mainnet", "0xbeb5fc579115071764c7423a4f12edde41f106ed", 10, "OP_MAINNET_RPC_URLS"),
    op_stack("base", "0x49048044d57e1c92a77f79988d21fa8faf74e97e", 8453, "BASE_RPC_URLS"),
    op_stack("unichain", "0x0bd48f6b86a26d3a217d0fa6ffe2b491b956a7a2", 130, "UNICHAIN_RPC_URLS"),
    op_stack("mantle", "0xc54cb22944f2be476e02decfcd7e3e7d3e15a8fb", 5000, "MANTLE_RPC_URLS"),
    Chain(
        "scroll",
        534352,
        "SCROLL_RPC_URLS",
        contract="0x781e90f1c8fc4611c9b7497c3b47f99ef6969cbc",
        selector="0xe70fc93b",
        answer=TIMESTAMP,
        withdrawals="SELECT message_hash AS withdrawal_hash, block_number, block_date_time "
        "FROM `{database}`.int_scroll_message_relay FINAL",
    ),
]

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

    def __init__(self, url, host, chain):
        self.url = url
        self.host = host
        self.chain = chain
        self.blocked_until = 0.0
        self.backoff = BACKOFF_START_SECONDS
        self.finalized_block = None
        self.finalized_at = None
        self.has_answered = False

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
        """Returns whether the L2 sent withdrawal_hash, at the finalized tag. The first read checks the chain ID and notes
        the finalized block."""
        if self.finalized_block is None:
            chain_id = self.call("eth_chainId", [])
            if not isinstance(chain_id, str) or int(chain_id, 16) != self.chain.chain_id:
                raise RpcError(f"chain ID {str(chain_id)[:20]}, not {self.chain.chain_id}")
            block = self.call("eth_getBlockByNumber", ["finalized", False])
            self.finalized_at = int(block["timestamp"], 16)
            self.finalized_block = int(block["number"], 16)
        data = self.chain.selector + withdrawal_hash[2:]
        result = self.call("eth_call", [{"to": self.chain.contract, "data": data}, "finalized"])
        if not isinstance(result, str) or not self.chain.answer.fullmatch(result):
            raise RpcError(f"unexpected result {str(result)[:80]}")
        return int(result, 16) != 0

    def failed(self, error):
        self.blocked_until = time.monotonic() + self.backoff
        self.backoff = min(self.backoff * 2, BACKOFF_MAX_SECONDS)
        if error.throttled:
            Endpoint.interval = min(Endpoint.interval * 2, MAX_CALL_INTERVAL_SECONDS)

    def answered(self):
        self.has_answered = True
        self.backoff = BACKOFF_START_SECONDS


def endpoints_from_env(chain):
    """Returns one Endpoint per distinct host in the chain's variable, skipping malformed entries without printing them."""
    endpoints = {}
    for position, url in enumerate((u.strip() for u in os.environ.get(chain.rpc_urls_env, "").split(",")), start=1):
        if not url:
            continue
        parsed = urllib.parse.urlparse(url)
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            print(f"Ignoring entry {position} of {chain.rpc_urls_env}: not an http(s) URL")
            continue
        endpoints.setdefault(parsed.hostname, Endpoint(url, parsed.hostname, chain))
    return list(endpoints.values())


def read(endpoints, withdrawal_hash, proven_at):
    """Returns (sent, endpoints that answered, error): True from any endpoint, False once two endpoints past proven_at
    agree, None otherwise. Returns None instead when every endpoint is backing off, so the run stops."""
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
        if ep.finalized_at <= proven_at:
            errors.append(f"{ep.host}: finalized block {ep.finalized_block} is older than the proof")
            continue
        not_sent.append(ep)
        if len(not_sent) == 2:
            return False, not_sent, ""
    if not_sent:
        errors.insert(0, f"not confirmed: only {not_sent[0].host} returned false")
    return None, not_sent, "; ".join(errors)


def row(task_start, chain, withdrawal_hash, sent, answered, error):
    return {
        "updated_date_time": task_start,
        "chain": chain.name,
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


def pending_withdrawals(url, database, table, chain):
    """(hash, first proof time) of proven withdrawals without a true answer that were never read, or were last read
    over an hour ago and have no answer or a false answer within 14 days of their last proof. Newest proofs first."""
    out = clickhouse(
        url,
        f"""
        SELECT p.withdrawal_hash, toUnixTimestamp(p.first_proven_at)
        FROM (
            SELECT
                withdrawal_hash,
                min(block_date_time) AS first_proven_at,
                max(block_number) AS last_proof_block,
                max(block_date_time) AS last_proven_at
            FROM ({chain.withdrawals.format(database=database)})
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
            WHERE chain = '{chain.name}'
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
    return json.loads(out).get("data", []) if out.strip() else []


def check_chain(chain, endpoints, withdrawals, insert, task_start, deadline):
    """Reads one chain's withdrawals until the deadline. Returns False when some were tried and no endpoint answered."""
    print(f"{chain.name}: reading {len(withdrawals)} withdrawal hashes from {', '.join(ep.host for ep in endpoints)}")
    if len(endpoints) < 2:
        print(f"Only one host in {chain.rpc_urls_env}, so no false answer can be confirmed")
    pending, counts, tried = [], {True: 0, False: 0, None: 0}, False
    for withdrawal_hash, proven_at in withdrawals:
        if time.monotonic() > deadline:
            print("Out of time; the rest wait for the next run")
            break
        tried = True
        answer = read(endpoints, withdrawal_hash, proven_at)
        if answer is None:
            print("Every endpoint is backing off; stopping until the next run")
            break
        pending.append(row(task_start, chain, withdrawal_hash, *answer))
        counts[answer[0]] += 1
        if answer[0] is not True:
            print(f"  {withdrawal_hash}: sent={answer[0]} {answer[2]}")
        if len(pending) >= INSERT_EVERY:
            insert(pending)
            pending = []
    insert(pending)
    print(f"{chain.name}: {counts[True]} sent, {counts[False]} not sent, {counts[None]} unconfirmed")
    return not tried or any(ep.has_answered for ep in endpoints)


def main():
    task_start = int(os.environ.get("TASK_START", int(datetime.now().timestamp())))
    if "--dry-run" in sys.argv:
        args = [a for a in sys.argv[1:] if a != "--dry-run"]
        chain = next((c for c in CHAINS if args and c.name == args[0]), None)
        if chain is None:
            print(f"Usage: --dry-run CHAIN HASH..., with CHAIN one of {', '.join(c.name for c in CHAINS)}", file=sys.stderr)
            return 1
        endpoints = endpoints_from_env(chain)
        if not endpoints:
            print(f"Skipping: {chain.rpc_urls_env} not set")
            return 0

        def show(rows):
            for r in rows:
                print(json.dumps(r))

        withdrawals = [(a.lower(), 0) for a in args[1:]]
        return 0 if check_chain(chain, endpoints, withdrawals, show, task_start, time.monotonic() + RUN_SECONDS) else 1

    configured = []
    for chain in CHAINS:
        if endpoints := endpoints_from_env(chain):
            configured.append((chain, endpoints))
        else:
            print(f"{chain.name}: skipped, {chain.rpc_urls_env} has no endpoint")
    if not configured:
        return 0

    url, database, table = os.environ["CLICKHOUSE_URL"], os.environ["SELF_DATABASE"], os.environ["SELF_TABLE"]

    def insert(rows):
        if rows:
            clickhouse(url, f"INSERT INTO `{database}`.`{table}` FORMAT JSONEachRow", "\n".join(json.dumps(r) for r in rows))

    start = time.monotonic()
    silent = []
    for position, (chain, endpoints) in enumerate(configured, start=1):
        # Each chain gets an equal share of the run, plus what the chains before it left.
        deadline = start + RUN_SECONDS * position / len(configured)
        Endpoint.interval = CALL_INTERVAL_SECONDS
        if not check_chain(chain, endpoints, pending_withdrawals(url, database, table, chain), insert, task_start, deadline):
            silent.append(chain.name)
    if silent:
        print(f"ERROR: no endpoint answered for {', '.join(silent)}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
