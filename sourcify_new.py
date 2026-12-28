#!/usr/bin/env python3
"""sourcify_new.py — recently verified contracts per chain (Sourcify v2), for GitHub Actions.

Usage: python sourcify_new.py --chain ethereum --limit 40
Read-only (public API). Prints the newest verified contracts (address, verifiedAt, match).
"""
import argparse
import json
import sys
import time
import urllib.error
import urllib.request

CHAINS = {
    "ethereum": 1,
    "optimism": 10,
    "bsc": 56,
    "polygon": 137,
    "base": 8453,
    "arbitrum": 42161,
    "avalanche": 43114,
}
UA = "pulse-hunter-sourcify/1.0"


def get(url, tries=4):
    last = None
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=40) as r:
                return json.load(r)
        except Exception as e:
            last = e
            time.sleep(1 + i)
    raise last if last else RuntimeError("get failed")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--chain", required=True, choices=list(CHAINS))
    ap.add_argument("--limit", type=int, default=40)
    ap.add_argument("--min-age-min", type=int, default=0, help="skip contracts verified less than this many minutes ago")
    a = ap.parse_args()
    cid = CHAINS[a.chain]
    url = "https://sourcify.dev/server/v2/contracts/%d?limit=%d&sort=desc" % (cid, min(max(a.limit, 1), 200))
    d = get(url)
    items = d.get("results") or []
    rows = []
    for it in items[: a.limit]:
        rows.append((it.get("verifiedAt") or "", it.get("address") or "", it.get("match") or ""))
    print("## sourcify new %s (chain %d): %d newest verified" % (a.chain, cid, len(rows)))
    print("| verifiedAt | address | match |")
    print("|---|---|---|")
    for (va, addr, m) in rows:
        print("| %s | `%s` | %s |" % (va, addr, m))
    return 0


if __name__ == "__main__":
    sys.exit(main())
