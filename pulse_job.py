#!/usr/bin/env python3
"""pulse_job.py — cloud worker for GitHub Actions (zero local CPU).

Usage (matrix job):
  python pulse_job.py --network eth --min-reserve 50000
  python pulse_job.py --protocols
Prints a summary; appends to $GITHUB_STEP_SUMMARY if set; optional Telegram alert
via env TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID.
"""
import argparse
import json
import os
import sys
import time
import urllib.request
import urllib.parse
from datetime import datetime, timezone

UA = {"User-Agent": "Mozilla/5.0", "Accept": "application/json"}
NET_EXPL = {"eth": "https://etherscan.io", "base": "https://basescan.org", "arbitrum": "https://arbiscan.io",
            "optimism": "https://optimistic.etherscan.io", "polygon_pos": "https://polygonscan.com",
            "bsc": "https://bscscan.com", "avax": "https://snowtrace.io"}


def get(url, timeout=30):
    last = None
    for i in range(7):
        try:
            req = urllib.request.Request(url, headers=UA)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read().decode("utf-8", "replace"))
        except Exception as e:
            last = e
            msg = str(e)
            if "429" in msg or "Too Many" in msg or "timed out" in msg:
                time.sleep(8 + i * 8)
                continue
            raise
    raise last


TG_ENABLED = True  # restored: full visibility feed (user wants everything in front of him)


def send_tg(text):
    if not TG_ENABLED:
        return
    tok = os.environ.get("TELEGRAM_BOT_TOKEN")
    chat = os.environ.get("TELEGRAM_CHAT_ID")
    if not tok or not chat:
        return
    try:
        data = urllib.parse.urlencode({"chat_id": chat, "text": text[:3900]}).encode()
        req = urllib.request.Request("https://api.telegram.org/bot%s/sendMessage" % tok, data=data)
        urllib.request.urlopen(req, timeout=15).read()
    except Exception as e:
        print("telegram err", str(e)[:120])


def summary(md):
    p = os.environ.get("GITHUB_STEP_SUMMARY")
    if p:
        try:
            with open(p, "a", encoding="utf-8") as f:
                f.write(md + "\n")
        except Exception:
            pass


def pools(net, min_reserve, top):
    j = get("https://api.geckoterminal.com/api/v2/networks/%s/new_pools?page=1" % net)
    rows = []
    for d in j.get("data") or []:
        a = d.get("attributes") or {}
        try:
            r = float(a.get("reserve_in_usd") or 0)
        except Exception:
            r = 0.0
        if r >= min_reserve:
            rows.append({"pool": a.get("address"), "name": a.get("name"), "reserve_usd": round(r),
                         "created": a.get("pool_created_at"), "vol_h24": (a.get("volume_usd") or {}).get("h24")})
    rows.sort(key=lambda x: -x["reserve_usd"])
    rows = rows[:top]
    md = ["## %s new pools >= $%d (%d shown)" % (net, min_reserve, len(rows)), "| pool | name | reserve$ | created |", "|---|---|---:|---|"]
    for r in rows:
        md.append("| `%s` | %s | %s | %s |" % (r["pool"], r["name"], r["reserve_usd"], r["created"]))
    print("\n".join(md))
    summary("\n".join(md))
    big = [r for r in rows if r["reserve_usd"] >= 1000000]
    if big:
        lines = ["🔥 عقد بانتظار التدقيق — أولوية قصوى", "━━━━━━━━━━━━━━"]
        ex = NET_EXPL.get(net, "")
        for r in big[:5]:
            lines.append("🏦 العقد: %s" % r["pool"])
            lines.append("📛 الاسم: %s" % r["name"])
            lines.append("🌐 الشبكة: %s | 💧 السيولة: $%s" % (net, r["reserve_usd"]))
            lines.append("🕒 الإنشاء: %s" % r.get("created"))
            if ex:
                lines.append("🔗 %s/address/%s" % (ex, r["pool"]))
            lines.append("💰 الربح المتوقع: غير مقدَّر — عقد جديد يحتاج تدقيق")
            lines.append("")
        send_tg("\n".join(lines).strip())
    return rows


def protocols(min_tvl, days, top):
    arr = get("https://api.llama.fi/protocols", timeout=90)
    now = time.time()
    rows = []
    for p in arr:
        la = p.get("listedAt") or 0
        tvl = p.get("tvl") or 0
        if la > now - days * 86400 and tvl >= min_tvl:
            rows.append({"slug": p.get("slug"), "name": p.get("name"), "tvl": round(tvl),
                         "category": p.get("category"), "chains": p.get("chains"),
                         "address": p.get("address"),
                         "listed": datetime.fromtimestamp(la, timezone.utc).strftime("%Y-%m-%d")})
    rows.sort(key=lambda x: -x["tvl"])
    rows = rows[:top]
    md = ["## new DeFiLlama protocols last %dd >= $%d" % (days, min_tvl), "| name | slug | tvl | cat | chains | address |", "|---|---|---:|---|---|---|"]
    for r in rows:
        md.append("| %s | %s | %s | %s | %s | %s |" % (r["name"], r["slug"], r["tvl"], r["category"], ",".join((r["chains"] or [])[:4]), r["address"]))
    print("\n".join(md))
    summary("\n".join(md))
    bigp = [r for r in rows if r["tvl"] >= 5000000]
    if bigp:
        lines = ["🔥 بروتوكول جديد بانتظار التدقيق — أولوية قصوى", "━━━━━━━━━━━━━━"]
        for r in bigp[:5]:
            lines.append("📛 %s (%s)" % (r["name"], r.get("slug")))
            lines.append("🏷️ الفئة: %s | 💧 TVL: $%s" % (r.get("category"), r["tvl"]))
            lines.append("🌐 السلاسل: %s" % (",".join((r.get("chains") or [])[:4])))
            if r.get("address"):
                lines.append("🏦 العقد: %s" % r["address"])
            lines.append("💰 الربح المتوقع: غير مقدَّر — بروتوكول جديد")
            lines.append("")
        send_tg("\n".join(lines).strip())
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--network", default=None)
    ap.add_argument("--protocols", action="store_true")
    ap.add_argument("--min-reserve", type=float, default=50000.0)
    ap.add_argument("--min-tvl", type=float, default=200000.0)
    ap.add_argument("--days", type=int, default=5)
    ap.add_argument("--top", type=int, default=8)
    a = ap.parse_args()
    if a.protocols:
        protocols(a.min_tvl, a.days, a.top)
    elif a.network:
        pools(a.network, a.min_reserve, a.top)
    else:
        ap.print_help()
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
