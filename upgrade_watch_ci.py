#!/usr/bin/env python3
"""upgrade_watch_ci.py — EIP-1967 `Upgraded(address)` watcher via eth_getLogs (GitHub Actions).

Usage: python upgrade_watch_ci.py --chain ethereum --blocks 300
Read-only. Prints every proxy upgrade event found in the last N blocks.
"""
import argparse
import json
import os
import sys
import time
import urllib.request

# keccak256("Upgraded(address)") — EIP-1967
TOPIC_UPGRADED = "0xbc7cd75a20ee27fd9adebab32041f755214dbc6bffa90cc0225b39da2e5c2d3b"
HERE = os.path.dirname(os.path.abspath(__file__))

RPCS = {
    "ethereum": ["https://ethereum.publicnode.com", "https://eth.drpc.org"],
    "base": ["https://base.publicnode.com", "https://base.drpc.org"],
    "arbitrum": ["https://arbitrum.publicnode.com", "https://arbitrum.drpc.org"],
    "optimism": ["https://optimism.publicnode.com", "https://optimism.drpc.org"],
    "polygon": ["https://polygon-bor-rpc.publicnode.com", "https://polygon.drpc.org"],
    "bsc": ["https://bsc-rpc.publicnode.com", "https://bsc.drpc.org"],
    "avalanche": ["https://avalanche-c-chain-rpc.publicnode.com", "https://avalanche.drpc.org"],
}


def rpc(url, method, params, timeout=30):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        j = json.load(r)
    if j.get("error"):
        raise RuntimeError(str(j["error"])[:160])
    return j.get("result")


def rpc_multi(urls, method, params, tries=2, timeout=45):
    last = None
    for u in urls:
        for _ in range(tries):
            try:
                return rpc(u, method, params, timeout)
            except Exception as e:
                last = e
                time.sleep(0.6)
    raise last if last else RuntimeError("rpc failed")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--chain", required=True, choices=list(RPCS))
    ap.add_argument("--blocks", type=int, default=300)
    ap.add_argument("--chunk", type=int, default=0, help="split range into chunks of this size (0 = single call)")
    a = ap.parse_args()

    urls = RPCS[a.chain]
    try:
        tg = json.load(open(os.path.join(HERE, "upgrade_targets_ci.json"), encoding="utf-8"))
        watch = tg.get(a.chain) or []
    except Exception:
        watch = []

    latest = int(rpc_multi(urls, "eth_blockNumber", []), 16)
    start = max(0, latest - a.blocks)
    step = a.chunk if a.chunk > 0 else (latest - start + 1)
    rows = []
    lo = start
    filtered_mode = False
    while lo <= latest:
        hi = min(latest, lo + step - 1)
        flt = {"fromBlock": hex(lo), "toBlock": hex(hi), "topics": [TOPIC_UPGRADED]}
        logs = None
        if not filtered_mode:
            try:
                logs = rpc_multi(urls, "eth_getLogs", [flt])
            except Exception:
                logs = None
        if logs is None and watch:
            # some public RPCs require an address filter; fall back to the watch list
            filtered_mode = True
            acc = []
            ok = True
            for i in range(0, len(watch), 5):
                try:
                    got = rpc_multi(urls, "eth_getLogs", [dict(flt, address=watch[i:i + 5])])
                    acc.extend(got or [])
                except Exception:
                    ok = False
                    break
            if ok:
                logs = acc
        if logs is None:
            print("logs failed for", lo, hi)
        else:
            for lg in logs:
                t1 = (lg.get("topics") or ["", "0x"])[1]
                impl = "0x" + t1[-40:] if t1 and len(t1) >= 42 else "?"
                rows.append((int(lg.get("blockNumber", "0x0"), 16), lg.get("address", ""), impl, lg.get("transactionHash", "")))
        lo = hi + 1
    rows.sort()
    print("## upgrade_watch %s: %d Upgraded events in blocks %d..%d" % (a.chain, len(rows), start, latest))
    print("| block | proxy | new impl | tx |")
    print("|---:|---|---|---|")
    for (blk, proxy, impl, tx) in rows[-60:]:
        print("| %d | `%s` | `%s` | `%s` |" % (blk, proxy, impl, tx))
    return 0


if __name__ == "__main__":
    sys.exit(main())
