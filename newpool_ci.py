#!/usr/bin/env python3
"""newpool_ci.py — one-shot multi-chain new-pool scanner for GitHub Actions.

Usage: python newpool_ci.py --chain base --blocks 300
Scans Uniswap/Sushi/Pancake/QuickSwap/TraderJoe/Pangolin/Aerodrome/V4 new pool
events in the last N blocks, prints pools touching a known quote token (WETH,
USDC, USDT, WBNB, USDC.e, etc.). Read-only, no keys.
"""
import argparse
import json
import sys
import time
import urllib.request
from datetime import datetime, timezone

from eth_abi import decode as abi_decode
from eth_utils import keccak

T_PAIR = "0x" + keccak(text="PairCreated(address,address,address,uint256)").hex()
T_POOL3 = "0x" + keccak(text="PoolCreated(address,address,uint24,int24,address)").hex()
T_AERO = "0x" + keccak(text="PoolCreated(address,address,bool,address,uint256)").hex()
T_V4 = "0x" + keccak(text="Initialize(bytes32,address,address,uint24,int24,address,uint160,int24)").hex()
V4_MGR = "0x000000000004444c5dc75cB358380D2e3dE08A90"

# quote tokens we care about per chain (symbol -> address)
QUOTES = {
    "ethereum": {"0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2": "WETH", "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48": "USDC",
                 "0xdac17f958d2ee523a2206206994597c13d831ec7": "USDT", "0x6b175474e89094c44da98b954eedeac495271d0f": "DAI"},
    "base": {"0x4200000000000000000000000000000000000006": "WETH", "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913": "USDC",
             "0xd9aaec86b65d86f6a7b5b1b0c42ffa531710b6ca": "USDbC"},
    "arbitrum": {"0x82af49447d8a07e3bd95bd0d56f35241523fbab1": "WETH", "0xaf88d065e77c8cc2239327c5edb3a432268e5831": "USDC",
                 "0xfd086bc7cd5c481dcc9c85ebe478a1c0b69fcbb9": "USDT"},
    "optimism": {"0x4200000000000000000000000000000000000006": "WETH", "0x0b2c639c533813f4aa9d7837caf62653d097ff85": "USDC"},
    "polygon": {"0x0d500b1d8e8ef31e21c99d1db9a6444d3adf1270": "WPOL", "0x3c499c542cef5e3811e1192ce70d8cc03d5c3359": "USDC",
                "0x2791bca1f2de4661ed88a30c99a7a9449aa84174": "USDC.e"},
    "bsc": {"0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c": "WBNB", "0x55d398326f99059ff775485246999027b3197955": "USDT",
            "0x8ac76a51cc950d9822d68b83fe1ad97b32cd580d": "USDC"},
    "avalanche": {"0xb31f66aa3c1e785363f0875a1b74e27b85fd66c7": "WAVAX", "0xb97ef9ef8734c71904d8002f8b6bc66dd9c48a6e": "USDC",
                  "0x9702230a8ea53601f5cd2dc00fdbc13d4df4a8c7": "USDT"},
    "ink": {"0x4200000000000000000000000000000000000006": "WETH"},
    "unichain": {"0x4200000000000000000000000000000000000006": "WETH",
                 "0x078d782b760474a361dda0af3839290b0ef57ad6": "USDC"},
}

CHAINS = {
    "ethereum": {"id": 1, "rpcs": ["https://ethereum.publicnode.com", "https://eth.drpc.org"], "venues": [
        ("uni2", T_PAIR, "0x5C69bEe701ef814a2B6a3EDD4B1652CB9cc5aA6f"),
        ("sushi2", T_PAIR, "0xC0AEe478e3658e2610c5F7A4A2E1777cE9e4f2Ac"),
        ("uni3", T_POOL3, "0x1F98431c8aD98523631AE4a59f267346ea31F984"),
        ("uni4", T_V4, V4_MGR)]},
    "base": {"id": 8453, "rpcs": ["https://base.publicnode.com", "https://base.drpc.org"], "venues": [
        ("uni2", T_PAIR, "0x8909Dc15e40173Ff4699343b6eB8132c65e18eC6"),
        ("sushi2", T_PAIR, "0x71524B4f93c58fcbF659783284E38825f0622859"),
        ("uni3", T_POOL3, "0x33128a8fC17869897dcE68Ed026d694621f6FDfD"),
        ("aero", T_AERO, "0x420DD381b31aEf6683db6B902084cB0FFECe40Da"),
        ("uni4", T_V4, V4_MGR)]},
    "arbitrum": {"id": 42161, "rpcs": ["https://arb1.arbitrum.io/rpc", "https://arbitrum.drpc.org", "https://arbitrum.publicnode.com"], "venues": [
        ("uni2", T_PAIR, "0xf1D7CC64Fb4452F05c498126312eBE29f30Fbcf9"),
        ("sushi2", T_PAIR, "0xc35DADB65012eC5796536bD9864eD8773aBc74C4"),
        ("uni3", T_POOL3, "0x1F98431c8aD98523631AE4a59f267346ea31F984"),
        ("uni4", T_V4, V4_MGR)]},
    "optimism": {"id": 10, "rpcs": ["https://optimism.publicnode.com", "https://optimism.drpc.org"], "venues": [
        ("uni3", T_POOL3, "0x1F98431c8aD98523631AE4a59f267346ea31F984"),
        ("uni4", T_V4, V4_MGR)]},
    "polygon": {"id": 137, "rpcs": ["https://polygon-bor-rpc.publicnode.com", "https://polygon.drpc.org"], "venues": [
        ("quick", T_PAIR, "0x5757371414417b8C6CAad45bAeF941aBc7d3Ab32"),
        ("sushi2", T_PAIR, "0xc35DADB65012eC5796536bD9864eD8773aBc74C4"),
        ("uni3", T_POOL3, "0x1F98431c8aD98523631AE4a59f267346ea31F984"),
        ("uni4", T_V4, V4_MGR)]},
    "bsc": {"id": 56, "rpcs": ["https://bsc-rpc.publicnode.com", "https://bsc.drpc.org"], "venues": [
        ("pancake2", T_PAIR, "0xcA143Ce32Fe78f1f7019d7d551a6402fC5350c73"),
        ("biswap", T_PAIR, "0x858E3312ed3A876947EA49d572A7C42DE08af7EE"),
        ("pancake3", T_POOL3, "0x0BFbCF9fa4f9C56B0F40a671Ad40E0805A091865")]},
    "avalanche": {"id": 43114, "rpcs": ["https://avalanche-c-chain-rpc.publicnode.com", "https://avalanche.drpc.org"], "venues": [
        ("joe", T_PAIR, "0x9Ad6C38BE94206cA50bb0d90783181662f0Cfa10"),
        ("pangolin", T_PAIR, "0xefa94DE7a4656D787667C749f7E1223D71E9FD88")]},
    "ink": {"id": 57073, "rpcs": ["https://rpc-gel.inkonchain.com", "https://ink.drpc.org"], "venues": [
        ("uni3", T_POOL3, "0x1F98431c8aD98523631AE4a59f267346ea31F984")]},
    "unichain": {"id": 130, "rpcs": ["https://mainnet.unichain.org", "https://unichain-rpc.publicnode.com"], "venues": [
        ("uni3", T_POOL3, "0x1F98431c8aD98523631AE4a59f267346ea31F984"),
        ("uni4", T_V4, V4_MGR)]},
}


def rpc(url, method, params, timeout=25):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        j = json.loads(r.read())
    if "error" in j:
        raise RuntimeError(str(j["error"])[:160])
    return j.get("result")


def pick(cfg):
    for u in cfg["rpcs"]:
        try:
            if int(rpc(u, "eth_chainId", []), 16, ) == cfg["id"]:
                return u
        except Exception:
            pass
    return None


def sym(url, a):
    try:
        r = rpc(url, "eth_call", [{"to": a, "data": "0x95d89b41"}, "latest"])
        if r and r != "0x":
            b = bytes.fromhex(r[2:])
            if len(b) >= 64:
                try:
                    return abi_decode(["string"], b)[0][:16]
                except Exception:
                    return b[:32].rstrip(b"\x00").decode("utf-8", "replace")[:16]
            return b.rstrip(b"\x00").decode("utf-8", "replace")[:16]
    except Exception:
        pass
    return a[:8]


def taddr(t):
    return "0x" + t[-40:].lower()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--chain", required=True, choices=list(CHAINS))
    ap.add_argument("--blocks", type=int, default=300)
    a = ap.parse_args()
    cfg = CHAINS[a.chain]
    latest = None
    url = None
    for u in cfg["rpcs"]:
        try:
            latest = int(rpc(u, "eth_blockNumber", []), 16)
            url = u
            break
        except Exception:
            continue
    if latest is None:
        print("no rpc for", a.chain); return 1
    start = latest - a.blocks - 3
    end = latest - 3
    facts = [v[2] for v in cfg["venues"]]
    topics0 = list(dict.fromkeys(v[1] for v in cfg["venues"]))
    logs = None
    CH = 50  # chunk the range: several public RPCs cap eth_getLogs range/result size
    for u in [url] + [x for x in cfg["rpcs"] if x != url]:
        acc = []
        ok = True
        lo = start
        while lo <= end:
            hi = min(end, lo + CH - 1)
            try:
                acc.extend(rpc(u, "eth_getLogs", [{"fromBlock": hex(lo), "toBlock": hex(hi), "address": facts, "topics": [topics0]}], timeout=40) or [])
            except Exception:
                ok = False
                break
            lo = hi + 1
        if ok:
            logs = acc
            break
    if logs is None:
        print("getLogs failed on all rpcs for", a.chain); return 1
    vby = {v[2].lower(): v for v in cfg["venues"]}
    q = QUOTES[a.chain]
    rows = []
    for lg in logs:
        try:
            v = vby.get((lg.get("address") or "").lower())
            if not v:
                continue
            name, t0, fac = v
            tl = lg.get("topics") or []
            if not tl:
                continue
            if t0 == T_PAIR or t0 == T_AERO:
                c0, c1 = taddr(tl[1]), taddr(tl[2])
                if t0 == T_PAIR:
                    pool, _ = abi_decode(["address", "uint256"], bytes.fromhex(lg["data"][2:]))
                else:
                    pool, _ = abi_decode(["address", "uint256"], bytes.fromhex(lg["data"][2:]))
            elif t0 == T_POOL3:
                c0, c1 = taddr(tl[1]), taddr(tl[2])
                fee = int(tl[3], 16)
                _, pool = abi_decode(["int24", "address"], bytes.fromhex(lg["data"][2:]))
            else:
                c0, c1 = taddr(tl[2]), taddr(tl[3])
                d = bytes.fromhex(lg["data"][2:])
                fee, _, hooks, _, _ = abi_decode(["uint24", "int24", "address", "uint160", "int24"], d)
                pool = "0x" + tl[1][-40:]
            if not ((c0 in q) or (c1 in q)):
                continue
            s0 = q.get(c0) or sym(url, c0)
            s1 = q.get(c1) or sym(url, c1)
            rows.append((name, a.chain, int(lg["blockNumber"], 16), "%s/%s" % (s0, s1), pool if isinstance(pool, str) else str(pool)))
        except Exception:
            continue
    rows.sort(key=lambda x: -x[2])
    print("## %s: %d new pools in blocks %d..%d (showing %d)" % (a.chain, len(rows), start, end, min(len(rows), 40)))
    print("| venue | block | pair | pool |")
    print("|---|---:|---|---|")
    for r in rows[:40]:
        print("| %s | %d | %s | `%s` |" % (r[0], r[2], r[3], r[4] if r[4].startswith("0x") else r[4]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
