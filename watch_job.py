#!/usr/bin/env python3
"""watch_job.py — distinct cloud bots: 'depeg' (stablecoin peg monitor) and 'watchlist' (balances)."""
import json
import os
import sys
import urllib.parse
import urllib.request

UA = {"User-Agent": "Mozilla/5.0", "Accept": "application/json"}


def get(url, timeout=30):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8", "replace"))


def rpc(url, to, data, timeout=25):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "eth_call",
                       "params": [{"to": to, "data": data}, "latest"]}).encode()
    req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        j = json.loads(r.read())
    return j.get("result")


def emit(md):
    print(md)
    p = os.environ.get("GITHUB_STEP_SUMMARY")
    if p:
        open(p, "a", encoding="utf-8").write(md + "\n")


TG_ENABLED = False  # per user: Telegram only for real vulnerabilities


def send_tg(text):
    if not TG_ENABLED:
        return
    tok = os.environ.get("TELEGRAM_BOT_TOKEN")
    chat = os.environ.get("TELEGRAM_CHAT_ID")
    if not tok or not chat:
        return
    try:
        data = urllib.parse.urlencode({"chat_id": chat, "text": text[:3900]}).encode()
        urllib.request.urlopen(urllib.request.Request("https://api.telegram.org/bot%s/sendMessage" % tok, data=data), timeout=15).read()
    except Exception as e:
        print("tg err", str(e)[:120])


# DefiLlama coins ids (chain:address)
STABLES = [
    "ethereum:0xA0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",   # USDC
    "ethereum:0xdAC17F958D2ee523a2206206994597C13D831ec7",   # USDT
    "ethereum:0x6B175474E89094C44Da98b954EedeAC495271d0F",   # DAI
    "ethereum:0x4c9EDD5852cd905f086C759E8383e09bff1E68B3",   # USDe
    "ethereum:0x853d955aCEf822Db058eb8505911ED77F175b99e",   # FRAX
    "ethereum:0xf939E0A03FB07F59A73314E73794Be0E57ac1b4E",   # crvUSD
    "ethereum:0x40D16FC0246aD3160Ccc09B8D0D3A2cD28aE6C2f",   # GHO
    "ethereum:0x5f98805A4E8be255a32880FDeC7F6728C6568bA0",   # LUSD
    "ethereum:0x0000000000085d4780B73119b644AE5ecd22b376",   # TUSD
    "arbitrum:0xaf88d065e77c8cC2239327C5EDb3A432268e5831",   # USDC arb
    "base:0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913",       # USDC base
    "bsc:0x55d398326f99059fF775485246999027B3197955",         # USDT bsc
    "polygon_pos:0x3c499c542cEF5E3811e1192ce70d8cC03d5c3359", # USDC polygon
]

# (chain, rpc, token, symbol, holder)
WATCH = [
    ("ethereum", "https://ethereum.publicnode.com", "0xA0b86991c6218b36c1d19d4a2e9eb0ce3606eb48", "USDC", "0xbbbbbbb520d69a9775e85b458c58c648259fad5f"),
    ("ethereum", "https://ethereum.publicnode.com", "0xdac17f958d2ee523a2206206994597c13d831ec7", "USDT", "0xbbbbbbb520d69a9775e85b458c58c648259fad5f"),
    ("ethereum", "https://ethereum.publicnode.com", "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2", "WETH", "0xbbbbbbb520d69a9775e85b458c58c648259fad5f"),
    ("ethereum", "https://ethereum.publicnode.com", "0xA0b86991c6218b36c1d19d4a2e9eb0ce3606eb48", "USDC", "0x329239599afb305da0a2ec69c58f8a6697f9f88d"),
    ("ethereum", "https://ethereum.publicnode.com", "0xdac17f958d2ee523a2206206994597c13d831ec7", "USDT", "0x329239599afb305da0a2ec69c58f8a6697f9f88d"),
    ("ethereum", "https://ethereum.publicnode.com", "0x6b175474e89094c44da98b954eedeac495271d0f", "DAI", "0x329239599afb305da0a2ec69c58f8a6697f9f88d"),
    ("ethereum", "https://ethereum.publicnode.com", "0xA0b86991c6218b36c1d19d4a2e9eb0ce3606eb48", "USDC", "0xB929c7215c0ec8ebad5fbf73b1da63bccfff1896"),
    ("ethereum", "https://ethereum.publicnode.com", "0xdac17f958d2ee523a2206206994597c13d831ec7", "USDT", "0xB929c7215c0ec8ebad5fbf73b1da63bccfff1896"),
    ("ethereum", "https://ethereum.publicnode.com", "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2", "WETH", "0xB929c7215c0ec8ebad5fbf73b1da63bccfff1896"),
    ("base", "https://base.publicnode.com", "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913", "USDC", "0xbbbbbbb520d69a9775e85b458c58c648259fad5f"),
]


def depeg():
    ids = ",".join(STABLES)
    j = get("https://coins.llama.fi/prices/current/" + ids)
    coins = j.get("coins") or {}
    rows = []
    for k, v in coins.items():
        p = v.get("price")
        if p is None:
            continue
        rows.append((abs(p - 1.0), k, v.get("symbol"), p))
    rows.sort(reverse=True)
    md = ["## stablecoin peg monitor (%d coins)" % len(rows), "", "| coin | price | dev |", "|---|---:|---:|"]
    flagged = 0
    for d, k, sym, p in rows:
        mark = " ⚠️" if d > 0.005 else ""
        if mark:
            flagged += 1
        md.append("| %s %s%s | %.5f | %+.3f%% |" % (sym, k.split(":")[1][:10], mark, p, (p - 1) * 100))
    emit("\n".join(md))
    big = [(sym, p, k) for d, k, sym, p in rows if d > 0.05]
    if big:
        lines = ["🔥 انحراف حاد لعملة مستقرة — أولوية قصوى", "━━━━━━━━━━━━━━"]
        for sym, p, k in big[:5]:
            ch, addr = k.split(":", 1)
            lines.append("💵 العملة: %s" % sym)
            lines.append("💲 السعر: %.5f (الانحراف %+.2f%%)" % (p, (p - 1) * 100))
            lines.append("🌐 الشبكة: %s | 🏦 العقد: %s" % (ch, addr))
            lines.append("💰 الربح المتوقع: تحذير خسارة محتملة")
            lines.append("")
        send_tg("\n".join(lines).strip())


def watchlist():
    md = ["## watchlist balances", "", "| chain | holder | token | raw |", "|---|---|---|---:|"]
    for chain, rpc_url, token, sym, holder in WATCH:
        try:
            data = "0x70a08231" + holder.lower().replace("0x", "").rjust(64, "0")
            res = rpc(rpc_url, token, data)
            v = int(res, 16) if res and res != "0x" else 0
            md.append("| %s | %s | %s | %d |" % (chain, holder[:12], sym, v))
        except Exception as e:
            md.append("| %s | %s | %s | ERR %s |" % (chain, holder[:12], sym, str(e)[:40]))
    emit("\n".join(md))


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "depeg"
    if mode == "depeg":
        depeg()
    elif mode == "watchlist":
        watchlist()
    else:
        print("unknown mode", mode)
        sys.exit(1)
