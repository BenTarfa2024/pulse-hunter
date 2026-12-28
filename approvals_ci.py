#!/usr/bin/env python3
"""approvals_ci.py — newly created large/infinite ERC20 approvals in the last N blocks (GitHub Actions).

Usage: python approvals_ci.py --chain ethereum --blocks 200 --chunk 25 [--min-bits 200]
Read-only (eth_getLogs, chunked, multi-RPC). Prints approvals whose value >= 2**min_bits.
"""
import argparse
import json
import sys
import time
import urllib.request

TOPIC_APPROVAL = "0x8c5be1e5ebec7d5bd14f71427d1e84f3dd0314c0f7b2291e5b200ac8c7c3b925"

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
    ap.add_argument("--blocks", type=int, default=200)
    ap.add_argument("--chunk", type=int, default=25)
    ap.add_argument("--min-bits", type=int, default=200)
    ap.add_argument("--top", type=int, default=25)
    a = ap.parse_args()

    urls = RPCS[a.chain]
    latest = int(rpc_multi(urls, "eth_blockNumber", []), 16)
    start = max(0, latest - a.blocks)
    thr = 1 << a.min_bits
    rows = []
    lo = start
    fails = 0
    while lo <= latest:
        hi = min(latest, lo + a.chunk - 1)
        logs = None
        try:
            logs = rpc_multi(urls, "eth_getLogs", [{"fromBlock": hex(lo), "toBlock": hex(hi), "topics": [TOPIC_APPROVAL]}])
        except Exception:
            fails += 1
        if logs:
            for lg in logs:
                try:
                    val = int(lg.get("data", "0x0"), 16)
                    if val < thr:
                        continue
                    tl = lg.get("topics") or []
                    owner = "0x" + tl[1][-40:]
                    spender = "0x" + tl[2][-40:]
                    rows.append((int(lg.get("blockNumber", "0x0"), 16), lg.get("address", ""), owner, spender, val))
                except Exception:
                    continue
        lo = hi + 1
        time.sleep(0.1)
    rows.sort()
    print("## approvals %s: %d large approvals (>= 2^%d) in blocks %d..%d (chunk fails=%d)" % (a.chain, len(rows), a.min_bits, start, latest, fails))
    print("| block | token | owner | spender | value |")
    print("|---:|---|---|---|---|")
    for (blk, token, owner, spender, val) in rows[-a.top:]:
        print("| %d | `%s` | `%s` | `%s` | %s |" % (blk, token, owner, spender, val))
    return 0


if __name__ == "__main__":
    sys.exit(main())
