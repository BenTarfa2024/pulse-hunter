#!/usr/bin/env python3
"""watchlist_ci.py — watchlist balances (native + quote tokens) for GitHub Actions.

Usage: python watchlist_ci.py --chain ethereum [--limit 0]
Read-only. Reads watchlist_ci.json next to this script.
Prints a markdown table of watched addresses with native + token balances (non-zero only).
"""
import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
SELECTOR_BAL = "0x70a08231"  # balanceOf(address)

RPCS = {
    "ethereum": ["https://ethereum.publicnode.com", "https://eth.drpc.org"],
    "base": ["https://base.publicnode.com", "https://base.drpc.org"],
    "arbitrum": ["https://arbitrum.publicnode.com", "https://arbitrum.drpc.org"],
    "optimism": ["https://optimism.publicnode.com", "https://optimism.drpc.org"],
    "polygon": ["https://polygon-bor-rpc.publicnode.com", "https://polygon.drpc.org"],
    "bsc": ["https://bsc-rpc.publicnode.com", "https://bsc.drpc.org"],
    "avalanche": ["https://avalanche-c-chain-rpc.publicnode.com", "https://avalanche.drpc.org"],
}

# quote tokens per chain: (symbol, address, decimals)
TOKENS = {
    "ethereum": [("WETH", "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2", 18),
                 ("USDC", "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48", 6),
                 ("USDT", "0xdac17f958d2ee523a2206206994597c13d831ec7", 6),
                 ("DAI", "0x6b175474e89094c44da98b954eedeac495271d0f", 18)],
    "base": [("WETH", "0x4200000000000000000000000000000000000006", 18),
             ("USDC", "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913", 6),
             ("USDbC", "0xd9aaec86b65d86f6a7b5b1b0c42ffa531710b6ca", 6)],
    "arbitrum": [("WETH", "0x82af49447d8a07e3bd95bd0d56f35241523fbab1", 18),
                 ("USDC", "0xaf88d065e77c8cc2239327c5edb3a432268e5831", 6),
                 ("USDT", "0xfd086bc7cd5c481dcc9c85ebe478a1c0b69fcbb9", 6)],
    "optimism": [("WETH", "0x4200000000000000000000000000000000000006", 18),
                 ("USDC", "0x0b2c639c533813f4aa9d7837caf62653d097ff85", 6)],
    "polygon": [("WPOL", "0x0d500b1d8e8ef31e21c99d1db9a6444d3adf1270", 18),
                ("USDC", "0x3c499c542cef5e3811e1192ce70d8cc03d5c3359", 6),
                ("USDC.e", "0x2791bca1f2de4661ed88a30c99a7a9449aa84174", 6)],
    "bsc": [("WBNB", "0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c", 18),
            ("USDT", "0x55d398326f99059ff775485246999027b3197955", 18),
            ("USDC", "0x8ac76a51cc950d9822d68b83fe1ad97b32cd580d", 18)],
    "avalanche": [("WAVAX", "0xb31f66aa3c1e785363f0875a1b74e27b85fd66c7", 18),
                  ("USDC", "0xb97ef9ef8734c71904d8002f8b6bc66dd9c48a6e", 6),
                  ("USDT", "0x9702230a8ea53601f5cd2dc00fdbc13d4df4a8c7", 6)],
}

TIMEOUT = 25
RETRIES = 3


def rpc(url, method, params):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
        j = json.load(r)
    if "error" in j and j.get("error"):
        raise RuntimeError(str(j["error"])[:120])
    return j.get("result")


def pick(urls):
    for u in urls:
        try:
            cid = rpc(u, "eth_chainId", [])
            if cid:
                return u
        except Exception:
            continue
    return None


def rpc_retry(url, method, params, tries=RETRIES):
    last = None
    for i in range(tries):
        try:
            return rpc(url, method, params)
        except Exception as e:
            last = e
            time.sleep(0.5 + i)
    raise last if last else RuntimeError("rpc failed")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--chain", required=True, choices=list(RPCS))
    ap.add_argument("--limit", type=int, default=0)
    a = ap.parse_args()

    wl = json.load(open(os.path.join(HERE, "watchlist_ci.json"), encoding="utf-8"))
    entries = wl.get(a.chain) or []
    if a.limit > 0:
        entries = entries[: a.limit]
    if not entries:
        print("## watchlist %s: 0 addresses configured" % a.chain)
        return 0

    url = pick(RPCS[a.chain])
    if not url:
        print("no rpc for", a.chain)
        return 1

    toks = TOKENS[a.chain]
    rows = []
    for e in entries:
        addr = e["addr"].lower()
        tag = e.get("tag", "")
        try:
            nat = int(rpc_retry(url, "eth_getBalance", [addr, "latest"]), 16) / 1e18
        except Exception:
            nat = None
        parts = []
        for (sym, taddr, dec) in toks:
            data = SELECTOR_BAL + "0" * 24 + addr[2:]
            try:
                b = int(rpc_retry(url, "eth_call", [{"to": taddr, "data": data}, "latest"]), 16)
                if b > 0:
                    parts.append("%s=%.4f" % (sym, b / 10 ** dec))
            except Exception:
                continue
        rows.append((addr, tag, nat, ", ".join(parts)))

    print("## watchlist %s: %d addresses (block latest)" % (a.chain, len(rows)))
    print("| address | tag | native | tokens |")
    print("|---|---|---:|---|")
    for (addr, tag, nat, tk) in rows:
        print("| `%s` | %s | %s | %s |" % (addr, tag, ("%.6f" % nat) if nat is not None else "ERR", tk or "-"))
    nz = sum(1 for r in rows if (r[2] or 0) > 0 or r[3])
    print("non-zero:", nz, "/", len(rows))
    return 0


if __name__ == "__main__":
    sys.exit(main())
