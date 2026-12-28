#!/usr/bin/env python3
"""yields_ci.py — DefiLlama yields anomaly scanner for GitHub Actions.

Usage: python yields_ci.py --mode high_apy --min-tvl 1000000 --min-apy 100
       python yields_ci.py --mode big_tvl
Read-only (public API). Prints markdown tables of anomalous pools.
"""
import argparse
import json
import sys
import urllib.request

URL = "https://yields.llama.fi/pools"
UA = "pulse-hunter-yields/1.0"


def get(url):
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=90) as r:
        return json.load(r)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["high_apy", "big_tvl"], default="high_apy")
    ap.add_argument("--min-tvl", type=float, default=1_000_000)
    ap.add_argument("--min-apy", type=float, default=100)
    ap.add_argument("--max-apy", type=float, default=1_000_000)
    ap.add_argument("--top", type=int, default=30)
    a = ap.parse_args()

    d = get(URL)
    rows = d.get("data") or []
    if a.mode == "high_apy":
        sel = [r for r in rows if (r.get("tvlUsd") or 0) >= a.min_tvl
               and a.min_apy <= (r.get("apy") or 0) <= a.max_apy]
        sel.sort(key=lambda r: -(r.get("apy") or 0))
        title = "high_apy tvl>=%d apy>=%d" % (a.min_tvl, a.min_apy)
    else:
        sel = [r for r in rows if (r.get("tvlUsd") or 0) >= 50_000_000]
        sel.sort(key=lambda r: -(r.get("tvlUsd") or 0))
        title = "big_tvl tvl>=50M"

    print("## yields_anomaly %s (pools=%d, selected=%d)" % (title, len(rows), len(sel)))
    print("| pool | project | chain | symbol | tvlUsd | apy | apyBase | apyReward | ilRisk | meta |")
    print("|---|---|---|---|---:|---:|---:|---:|---|---|")
    for r in sel[: a.top]:
        print("| `%s` | %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
            str(r.get("pool"))[:66], r.get("project"), r.get("chain"), r.get("symbol"),
            ("%.0f" % (r.get("tvlUsd") or 0)), ("%.2f" % (r.get("apy") or 0)),
            r.get("apyBase"), r.get("apyReward"), r.get("ilRisk"), str(r.get("poolMeta") or "")[:40]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
