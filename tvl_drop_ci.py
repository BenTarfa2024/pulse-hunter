#!/usr/bin/env python3
"""tvl_drop_ci.py — DefiLlama protocols TVL drop watcher for GitHub Actions.

Usage: python tvl_drop_ci.py --window h1 --min-tvl 5000000 --drop 25
       python tvl_drop_ci.py --window d1 --min-tvl 5000000 --drop 30
Read-only (public API). Prints protocols with a sharp TVL drop in the chosen window.
"""
import argparse
import json
import sys
import urllib.request

URL = "https://api.llama.fi/protocols"
UA = "pulse-hunter-tvldrop/1.0"


def get(url):
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=90) as r:
        return json.load(r)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--window", choices=["h1", "d1", "d7"], default="h1")
    ap.add_argument("--min-tvl", type=float, default=5_000_000)
    ap.add_argument("--drop", type=float, default=25.0, help="abs %% drop threshold")
    ap.add_argument("--top", type=int, default=25)
    a = ap.parse_args()

    d = get(URL)
    key = {"h1": "change_1h", "d1": "change_1d", "d7": "change_7d"}[a.window]
    rows = []
    for p in d:
        try:
            tvl = p.get("tvl") or 0
            ch = p.get(key)
            if tvl >= a.min_tvl and ch is not None and ch <= -a.drop:
                rows.append((ch, tvl, p.get("name"), p.get("category"), p.get("chain"), p.get("slug")))
        except Exception:
            continue
    rows.sort(key=lambda r: r[0])
    print("## tvl_drop %s: %d protocols with %s <= -%s%% and tvl >= %s" % (a.window, len(rows), key, a.drop, int(a.min_tvl)))
    print("| protocol | chain | category | tvl_usd | %s%% |" % a.window)
    print("|---|---|---|---:|---:|")
    for (ch, tvl, name, cat, chain, slug) in rows[: a.top]:
        print("| %s (`%s`) | %s | %s | %d | %.1f |" % (name, slug, chain, cat, int(tvl), ch))
    return 0


if __name__ == "__main__":
    sys.exit(main())
