#!/usr/bin/env python3
"""whale_flows_ci.py — large token transfers involving watchlist addresses (GitHub Actions).

Usage: python whale_flows_ci.py --chain ethereum --blocks 60
Read-only (eth_getLogs on quote tokens, filtered by watchlist topics).
"""
import argparse
import json
import os
import sys
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from watchlist_ci import TOKENS, RPCS  # noqa: E402

TOPIC_TRANSFER = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"

# alert threshold per symbol (human units); default used when symbol not listed
MIN_AMOUNT = {
    "WETH": 0.5, "WBNB": 5, "WAVAX": 50, "WPOL": 5000,
    "USDC": 10000, "USDT": 10000, "USDbC": 10000, "DAI": 10000, "USDC.e": 10000,
}


def rpc(url, method, params, timeout=45):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        j = json.load(r)
    if j.get("error"):
        raise RuntimeError(str(j["error"])[:160])
    return j.get("result")


def rpc_multi(urls, method, params, tries=2):
    last = None
    for u in urls:
        for _ in range(tries):
            try:
                return rpc(u, method, params)
            except Exception as e:
                last = e
                time.sleep(0.6)
    raise last if last else RuntimeError("rpc failed")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--chain", required=True, choices=list(RPCS))
    ap.add_argument("--blocks", type=int, default=60)
    ap.add_argument("--chunk", type=int, default=30)
    ap.add_argument("--top", type=int, default=30)
    a = ap.parse_args()

    wl = json.load(open(os.path.join(HERE, "watchlist_ci.json"), encoding="utf-8")).get(a.chain) or []
    addrs = ["0x" + "0" * 24 + e["addr"].lower()[2:] for e in wl]
    if not addrs:
        print("## whale_flows %s: no watchlist addresses" % a.chain)
        return 0
    urls = RPCS[a.chain]
    latest = int(rpc_multi(urls, "eth_blockNumber", []), 16)
    start = max(0, latest - a.blocks)
    rows = []
    fails = 0
    for (sym, taddr, dec) in TOKENS[a.chain]:
        mn = MIN_AMOUNT.get(sym, 10000)
        for direction in ("out", "in"):
            topics = [TOPIC_TRANSFER, addrs, None] if direction == "out" else [TOPIC_TRANSFER, None, addrs]
            lo = start
            while lo <= latest:
                hi = min(latest, lo + a.chunk - 1)
                try:
                    logs = rpc_multi(urls, "eth_getLogs", [{"fromBlock": hex(lo), "toBlock": hex(hi),
                                                            "address": taddr, "topics": topics}]) or []
                except Exception:
                    fails += 1
                    logs = []
                for lg in logs:
                    try:
                        val = int(lg.get("data", "0x0"), 16) / 10 ** dec
                        if val < mn:
                            continue
                        tl = lg.get("topics") or []
                        frm = "0x" + tl[1][-40:]
                        to = "0x" + tl[2][-40:]
                        rows.append((int(lg.get("blockNumber", "0x0"), 16), sym, val, frm, to))
                    except Exception:
                        continue
                lo = hi + 1
    rows.sort()
    print("## whale_flows %s: %d large transfers in blocks %d..%d (watch=%d addrs, chunk_fails=%d)" % (
        a.chain, len(rows), start, latest, len(wl), fails))
    print("| block | token | amount | from | to |")
    print("|---:|---|---:|---|---|")
    for (blk, sym, val, frm, to) in rows[-a.top:]:
        print("| %d | %s | %.4f | `%s` | `%s` |" % (blk, sym, val, frm, to))
    return 0


if __name__ == "__main__":
    sys.exit(main())
