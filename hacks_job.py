#!/usr/bin/env python3
"""hacks_job.py — DefiLlama /hacks feed watcher (cloud worker, zero local cost)."""
import json
import os
import sys
import time
import urllib.request
from datetime import datetime, timezone


def get(url, timeout=40):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8", "replace"))


def main():
    days = int(sys.argv[1]) if len(sys.argv) > 1 else 3
    arr = get("https://api.llama.fi/hacks")
    now = time.time()
    rows = []
    for h in arr or []:
        t = h.get("date") or 0
        if t > now - days * 86400:
            rows.append(h)
    rows.sort(key=lambda x: -(x.get("date") or 0))
    md = ["## DefiLlama hacks last %dd (%d)" % (days, len(rows)), "", "| date | name | amount | chain | classification |", "|---|---|---:|---|---|"]
    for h in rows[:30]:
        d = datetime.fromtimestamp(h.get("date", 0), timezone.utc).strftime("%Y-%m-%d %H:%M")
        md.append("| %s | %s | %s | %s | %s |" % (d, h.get("name"), h.get("amount"), ",".join(h.get("chain") or [])[:40], str(h.get("classification"))[:40]))
    out = "\n".join(md)
    print(out)
    p = os.environ.get("GITHUB_STEP_SUMMARY")
    if p:
        open(p, "a", encoding="utf-8").write(out + "\n")


if __name__ == "__main__":
    main()
