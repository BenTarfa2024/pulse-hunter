#!/usr/bin/env python3
"""
arb_scanner.py - read-only multi-hop DEX arbitrage scanner (Ethereum, Base, Arbitrum).

Every network interaction is a read-only JSON-RPC call (eth_call / eth_chainId /
eth_blockNumber / eth_gasPrice / eth_getBlockByNumber).  The scanner never signs,
sends or simulates a state-changing transaction.

Pipeline
  1. discover pools via factory getPair (V2) / getPool(fee) (V3) for every token pair
  2. load reserves (V2 getReserves) / slot0 + liquidity (V3) in JSON-RPC batches
  3. derive USD prices from stablecoin anchors, drop pools below --min-liquidity-usd
  4. build a log-rate graph (fees included), SPFA check for negative cycles and
     bounded DFS enumeration of all simple cycles of length 2..--hops
  5. for the best spot cycles, quote hop-by-hop with V2 router getAmountsOut /
     Uniswap V3 QuoterV2 (QuoterV1 revert-decoding), falling back to exact
     reserve-implied math when an on-chain quote is unavailable
  6. net = gross - gas (baseFee + priority, --gas-per-hop * hops), filter and report
"""
from __future__ import annotations

import argparse
import json
import math
import os
import re
import sys
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import requests
from eth_abi import decode as abi_decode
from eth_abi import encode as abi_encode
from eth_utils import keccak

Q96 = 1 << 96
ZERO = "0x0000000000000000000000000000000000000000"
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
SECRETS_FILE = r"C:\Users\FUJITSU\.config\opencode\.secrets\crypto-secrets.sh"
GWEI = 1_000_000_000

# ---------------------------------------------------------------------------
# Chain / venue configuration (addresses verified against official docs)
# ---------------------------------------------------------------------------
CHAINS = {
    "ethereum": {
        "chain_id": 1,
        "native": "WETH",
        "alchemy_host": "eth-mainnet.g.alchemy.com",
        "env_keys": ["ALCHEMY_RPC_ETH_3", "ALCHEMY_RPC_ETH", "ALCHEMY_RPC_ETH_2"],
        "generic_env": ["RPC_ETH", "RPC_ETH_ALT"],
        "public": ["https://ethereum.publicnode.com", "https://eth.drpc.org"],
        "default_priority_gwei": 1.0,
        "venues": [
            {"name": "uniswap_v2", "kind": "v2", "short": "UniV2", "fee_bps": 30,
             "factory": "0x5C69bEe701ef814a2B6a3EDD4B1652CB9cc5aA6f",
             "router": "0x7a250d5630B4cF539739dF2C5dAcb4c659F2488D"},
            {"name": "sushiswap_v2", "kind": "v2", "short": "SushiV2", "fee_bps": 30,
             "factory": "0xC0AEe478e3658e2610c5F7A4A2E1777cE9e4f2Ac",
             "router": "0xd9e1cE17f2641f24aE83637ab66a2cca9C378B9F"},
            {"name": "uniswap_v3", "kind": "v3", "short": "UniV3",
             "factory": "0x1F98431c8aD98523631AE4a59f267346ea31F984",
             "fees": [500, 3000, 10000],
             "quoter_v2": "0x61fFE014bA17989E743c5F6cB21bF9697530B21e",
             "quoter_v1": "0xb27308f9F90D607463bb33eA1BeBb41C27CE5AB6"},
        ],
    },
    "base": {
        "chain_id": 8453,
        "native": "WETH",
        "alchemy_host": "base-mainnet.g.alchemy.com",
        "env_keys": [],
        "generic_env": ["RPC_BASE", "RPC_BASE_ALT"],
        "public": ["https://base.publicnode.com", "https://base.drpc.org"],
        "default_priority_gwei": 0.005,
        "venues": [
            {"name": "uniswap_v2", "kind": "v2", "short": "UniV2", "fee_bps": 30,
             "factory": "0x8909Dc15e40173Ff4699343b6eB8132c65e18eC6",
             "router": "0x4752ba5DBc23f44D87826276BF6Fd6b1C372aD24"},
            {"name": "sushiswap_v2", "kind": "v2", "short": "SushiV2", "fee_bps": 30,
             "factory": "0x71524B4f93c58fcbF659783284E38825f0622859",
             "router": "0x6BDED42c6DA8FBf0d2bA55B2fa120C5e0c8D7891"},
            {"name": "uniswap_v3", "kind": "v3", "short": "UniV3",
             "factory": "0x33128a8fC17869897dcE68Ed026d694621f6FDfD",
             "fees": [500, 3000, 10000],
             "quoter_v2": "0x3d4e44Eb1374240CE5F1B871ab261CD16335B76a",
             "quoter_v1": None},
        ],
    },
    "arbitrum": {
        "chain_id": 42161,
        "native": "WETH",
        "alchemy_host": "arb-mainnet.g.alchemy.com",
        "env_keys": [],
        "generic_env": ["RPC_ARB", "RPC_ARB_ALT"],
        "public": ["https://arbitrum.publicnode.com", "https://arbitrum.drpc.org"],
        "default_priority_gwei": 0.01,
        "venues": [
            {"name": "uniswap_v2", "kind": "v2", "short": "UniV2", "fee_bps": 30,
             "factory": "0xf1D7CC64Fb4452F05c498126312eBE29f30Fbcf9",
             "router": "0x4752ba5DBc23f44D87826276BF6Fd6b1C372aD24"},
            {"name": "sushiswap_v2", "kind": "v2", "short": "SushiV2", "fee_bps": 30,
             "factory": "0xc35DADB65012eC5796536bD9864eD8773aBc74C4",
             "router": "0x1b02dA8Cb0d097eB8D57A175b88c7D8b47997506"},
            {"name": "uniswap_v3", "kind": "v3", "short": "UniV3",
             "factory": "0x1F98431c8aD98523631AE4a59f267346ea31F984",
             "fees": [500, 3000, 10000],
             "quoter_v2": "0x61fFE014bA17989E743c5F6cB21bF9697530B21e",
             "quoter_v1": "0xb27308f9F90D607463bb33eA1BeBb41C27CE5AB6"},
        ],
    },
    "optimism": {
        "chain_id": 10,
        "native": "WETH",
        "alchemy_host": "opt-mainnet.g.alchemy.com",
        "env_keys": [],
        "generic_env": ["RPC_OPT", "RPC_OPT_ALT"],
        "public": ["https://optimism.publicnode.com", "https://optimism.drpc.org"],
        "default_priority_gwei": 0.001,
        "venues": [
            {"name": "uniswap_v3", "kind": "v3", "short": "UniV3",
             "factory": "0x1F98431c8aD98523631AE4a59f267346ea31F984",
             "fees": [500, 3000, 10000],
             "quoter_v2": "0x61fFE014bA17989E743c5F6cB21bF9697530B21e",
             "quoter_v1": "0xb27308f9F90D607463bb33eA1BeBb41C27CE5AB6"},
        ],
    },
    "polygon": {
        "chain_id": 137,
        "native": "WPOL",
        "alchemy_host": "polygon-mainnet.g.alchemy.com",
        "env_keys": [],
        "generic_env": ["RPC_POLY", "RPC_POLY_ALT"],
        "public": ["https://polygon-bor-rpc.publicnode.com", "https://polygon.drpc.org"],
        "default_priority_gwei": 5.0,
        "venues": [
            {"name": "quickswap_v2", "kind": "v2", "short": "QuickV2", "fee_bps": 30,
             "factory": "0x5757371414417b8C6CAad45bAeF941aBc7d3Ab32",
             "router": "0xa5E0829CaCEd8fFDD4De3c43696c57F7D7A678ff"},
            {"name": "sushiswap_v2", "kind": "v2", "short": "SushiV2", "fee_bps": 30,
             "factory": "0xc35DADB65012eC5796536bD9864eD8773aBc74C4",
             "router": "0x1b02dA8Cb0d097eB8D57A175b88c7D8b47997506"},
            {"name": "uniswap_v3", "kind": "v3", "short": "UniV3",
             "factory": "0x1F98431c8aD98523631AE4a59f267346ea31F984",
             "fees": [500, 3000, 10000],
             "quoter_v2": "0x61fFE014bA17989E743c5F6cB21bF9697530B21e",
             "quoter_v1": "0xb27308f9F90D607463bb33eA1BeBb41C27CE5AB6"},
        ],
    },
    "bsc": {
        "chain_id": 56,
        "native": "WBNB",
        "alchemy_host": "bnb-mainnet.g.alchemy.com",
        "env_keys": [],
        "generic_env": ["RPC_BSC", "RPC_BSC_ALT"],
        "public": ["https://bsc-rpc.publicnode.com", "https://bsc.drpc.org"],
        "default_priority_gwei": 0.1,
        "venues": [
            {"name": "pancakeswap_v2", "kind": "v2", "short": "PancakeV2", "fee_bps": 25,
             "factory": "0xcA143Ce32Fe78f1f7019d7d551a6402fC5350c73",
             "router": "0x10ED43C718714eb63d5aA57B78B54704E256024E"},
            {"name": "biswap_v2", "kind": "v2", "short": "BiswapV2", "fee_bps": 20,
             "factory": "0x858E3312ed3A876947EA49d572A7C42DE08af7EE",
             "router": "0x3a6d8cA21D1CF76F653A67577FA0D27453350dD8"},
            {"name": "pancakeswap_v3", "kind": "v3", "short": "PancakeV3",
             "factory": "0x0BFbCF9fa4f9C56B0F40a671Ad40E0805A091865",
             "fees": [100, 500, 2500, 10000],
             "quoter_v2": None,
             "quoter_v1": None},
        ],
    },
    "avalanche": {
        "chain_id": 43114,
        "native": "WAVAX",
        "alchemy_host": "avax-mainnet.g.alchemy.com",
        "env_keys": [],
        "generic_env": ["RPC_AVAX", "RPC_AVAX_ALT"],
        "public": ["https://avalanche-c-chain-rpc.publicnode.com", "https://avalanche.drpc.org"],
        "default_priority_gwei": 1.0,
        "venues": [
            {"name": "traderjoe_v1", "kind": "v2", "short": "TraderJoe", "fee_bps": 30,
             "factory": "0x9Ad6C38BE94206cA50bb0d90783181662f0Cfa10",
             "router": "0x60aE616a439c7d7D10983673b61b72585f4D2834"},
            {"name": "pangolin_v1", "kind": "v2", "short": "Pangolin", "fee_bps": 30,
             "factory": "0xefa94DE7a4656D787667C749f7E1223D71E9FD88",
             "router": "0xE54Ca86531e17FADC60d79FB804d57Ea3504B9C"},
        ],
    },
}

# ABI signatures (selectors are derived with keccak at runtime)
SIG_GET_PAIR = "getPair(address,address)"
SIG_GET_POOL = "getPool(address,address,uint24)"
SIG_GET_RESERVES = "getReserves()"
SIG_SLOT0 = "slot0()"
SIG_LIQUIDITY = "liquidity()"
SIG_DECIMALS = "decimals()"
SIG_SYMBOL = "symbol()"
SIG_BALANCE_OF = "balanceOf(address)"
SIG_GET_AMOUNTS_OUT = "getAmountsOut(uint256,address[])"
SIG_Q2_SINGLE = "quoteExactInputSingle((address,address,uint256,uint24,uint160))"
SIG_Q1_SINGLE = "quoteExactInputSingle(address,address,uint24,uint256,uint160)"
_SEL_CACHE: dict[str, str] = {}


def sel(sig: str) -> str:
    s = _SEL_CACHE.get(sig)
    if s is None:
        s = keccak(text=sig)[:4].hex()
        _SEL_CACHE[sig] = s
    return s


def encode_call(to: str, sig: str, types=(), args=()) -> dict:
    data = "0x" + sel(sig) + abi_encode(list(types), list(args)).hex()
    return {"to": to, "data": data}


def rpc_call(to: str, sig: str, types=(), args=()) -> tuple:
    return ("eth_call", [encode_call(to, sig, types, args), "latest"])


def decode_result(types, res):
    """Decode ABI return data. Returns None on empty/invalid data."""
    if not res or not isinstance(res, str) or res == "0x":
        return None
    try:
        raw = bytes.fromhex(res[2:] if res.startswith("0x") else res)
        if not raw:
            return None
        return abi_decode(list(types), raw)
    except Exception:
        return None


def is_revert(err) -> bool:
    """True if a JSON-RPC error denotes an EVM revert / failed simulation (authoritative 'not executable')."""
    if not isinstance(err, dict):
        return False
    msg = str(err.get("message", "")).lower()
    return err.get("code") == 3 or "revert" in msg or "vm exception" in msg or "invalid opcode" in msg


def revert_hex(err):
    if not isinstance(err, dict):
        return None
    d = err.get("data")
    if isinstance(d, dict):
        d = d.get("data") or d.get("result")
    if isinstance(d, str) and d.startswith("0x") and len(d) >= 66:
        return d
    return None


# ---------------------------------------------------------------------------
# Secrets / RPC endpoints / JSON-RPC batch client
# ---------------------------------------------------------------------------
def load_secrets(path: str = SECRETS_FILE) -> dict:
    """Parse `export KEY=VALUE` lines (commented or not) from the secrets file."""
    env: dict[str, str] = {}
    if not path or not os.path.exists(path):
        return env
    try:
        txt = open(path, encoding="utf-8", errors="ignore").read()
    except OSError:
        return env
    for m in re.finditer(r'^\s*(?:#\s*)?(?:export\s+)?([A-Z0-9_]+)=["\']?([^"\'\r\n#]+)', txt, re.M):
        env[m.group(1)] = m.group(2).strip()
    return env


def mask_url(url: str) -> str:
    return re.sub(r"/v2/[^/\s]+", "/v2/<key>", re.sub(r"(quiknode\.pro/)[a-f0-9]+", r"\1<key>", url))


def rpc_candidates(chain: str, override: str | None = None) -> list[str]:
    cfg = CHAINS[chain]
    env = load_secrets()
    urls: list[str] = []
    if override:
        urls.append(override)
    env_override = os.environ.get(f"ARB_SCANNER_RPC_{chain.upper()}") or os.environ.get(f"{chain.upper()}_RPC")
    if env_override:
        urls.append(env_override)
    for k in cfg["env_keys"]:
        if env.get(k):
            urls.append(env[k])
    for keyname in ("ALCHEMY_KEY_3", "ALCHEMY_KEY"):
        key = env.get(keyname) or os.environ.get(keyname)
        if key:
            urls.append(f"https://{cfg['alchemy_host']}/v2/{key}")
    for k in cfg["generic_env"]:
        if env.get(k):
            urls.append(env[k])
    urls += cfg["public"]
    seen, out = set(), []
    for u in urls:
        u = u.strip().rstrip("/")
        if u and u not in seen:
            seen.add(u)
            out.append(u)
    return out


def _looks_like_batch_reject(msg: str) -> bool:
    m = (msg or "").lower()
    return any(k in m for k in ("batch", "too many", "limit", "exceed", "rate", "capacity", "oversize", "large"))


def _is_transport_err(e) -> bool:
    if e is None:
        return True
    if isinstance(e, dict):
        msg = str(e.get("message", "")).lower()
        code = e.get("code")
    else:
        msg, code = str(e).lower(), None
    if any(k in msg for k in ("revert", "invalid opcode", "out of gas", "execution", "vm exception")):
        return False
    if code in (-32005, 429, -32600, 413):
        return True
    return any(k in msg for k in ("rate", "limit", "too many", "batch", "timeout", "exceed", "capacity", "busy",
                                  "temporar", "unavailable", "header not found", "failed", "error"))


class RpcClient:
    """Keep-alive JSON-RPC client with parallel chunked batching and endpoint failover."""

    def __init__(self, chain: str, override: str | None = None, timeout: float = 60.0, workers: int = 5,
                 log=print):
        self.chain = chain
        self.chain_id = CHAINS[chain]["chain_id"]
        self.timeout = timeout
        self.workers = workers
        self.log = log
        self.retries = 2
        self.local = threading.local()
        self.urls = rpc_candidates(chain, override)
        self.url = ""
        self.block = 0
        self._pick()

    def _sess(self) -> requests.Session:
        s = getattr(self.local, "s", None)
        if s is None:
            s = requests.Session()
            s.headers.update({"Content-Type": "application/json", "User-Agent": "arb-scanner/1.0 (read-only)"})
            self.local.s = s
        return s

    def _post(self, url: str, payload):
        r = self._sess().post(url, json=payload, timeout=self.timeout)
        r.raise_for_status()
        return r.json()

    def _probe(self, url: str):
        t = time.time()
        try:
            j = self._post(url, [
                {"jsonrpc": "2.0", "id": 1, "method": "eth_chainId", "params": []},
                {"jsonrpc": "2.0", "id": 2, "method": "eth_blockNumber", "params": []},
            ])
            if isinstance(j, list) and len(j) >= 2:
                cid = int(j[0]["result"], 16)
                blk = int(j[1]["result"], 16)
                if cid == self.chain_id:
                    return url, blk, time.time() - t
        except Exception:
            pass
        return None

    def _pick(self):
        self.log(f"  probing {len(self.urls)} RPC endpoint(s) for {self.chain} ...")
        results = {}
        with ThreadPoolExecutor(max_workers=max(1, len(self.urls))) as ex:
            futs = {ex.submit(self._probe, u): i for i, u in enumerate(self.urls)}
            for f, i in futs.items():
                try:
                    r = f.result()
                except Exception:
                    r = None
                if r:
                    results[i] = r
        if not results:
            raise RuntimeError(f"no healthy RPC endpoint for {self.chain} (tried {len(self.urls)})")
        ordered = [results[i] for i in sorted(results)]  # endpoint preference order
        url, blk, lat = ordered[0]
        self.url = url
        self.block = max(r[1] for r in ordered)
        self.log(f"  RPC: {mask_url(url)} block={self.block} ({lat*1000:.0f} ms)")

    def failover(self):
        cur = self.url
        order = [u for u in self.urls if u != cur] + [cur]
        with ThreadPoolExecutor(max_workers=max(1, len(order))) as ex:
            for r in ex.map(self._probe, order):
                if r:
                    self.url = r[0]
                    self.log(f"  RPC failover -> {mask_url(self.url)}")
                    return True
        return False

    def rotate(self):
        """Switch to the next candidate endpoint (used between retry rounds)."""
        if len(self.urls) < 2:
            return
        i = self.urls.index(self.url) if self.url in self.urls else -1
        self.url = self.urls[(i + 1) % len(self.urls)]

    def _send_chunk(self, base: int, part: list, depth: int = 0) -> list:
        """One HTTP batch request. Never raises; returns per-call {'result','error'} dicts."""
        payload = [{"jsonrpc": "2.0", "id": base + i, "method": m, "params": p} for i, (m, p) in enumerate(part)]
        last_err = None
        for attempt in range(2):  # immediate retries for connection hiccups only
            try:
                j = self._post(self.url, payload)
            except Exception as e:
                last_err = e
                time.sleep(0.5 * (attempt + 1))
                continue
            if isinstance(j, dict):  # single error object -> batch rejected as a whole
                err = j.get("error", j)
                msg = str(err.get("message", "")) if isinstance(err, dict) else str(err)
                if depth < 4 and len(part) > 1 and _looks_like_batch_reject(msg + str(j)[:120]):
                    mid = len(part) // 2
                    return self._send_chunk(base, part[:mid], depth + 1) + self._send_chunk(base + mid, part[mid:], depth + 1)
                last_err = RuntimeError(msg[:150])
                break
            if not isinstance(j, list):
                last_err = RuntimeError(f"unexpected response: {str(j)[:100]}")
                continue
            res = [None] * len(part)
            for item in j:
                if not isinstance(item, dict):
                    continue
                rid = item.get("id")
                if isinstance(rid, int) and 0 <= rid - base < len(part):
                    if item.get("result") is not None:
                        res[rid - base] = {"result": item["result"], "error": None}
                    else:
                        res[rid - base] = {"result": None, "error": item.get("error")}
            return [x if x is not None else {"result": None, "error": {"message": "missing-from-batch", "code": -32005}}
                    for x in res]
        return [{"result": None, "error": {"message": f"rpc-failed: {last_err}", "code": -32005}} for _ in part]

    def batch_raw(self, calls: list, chunk: int = 100) -> list:
        """Send calls as JSON-RPC batches with per-call retry rounds (rate limits, missing ids, endpoint rotation).

        Returns a list of {'result','error'} dicts aligned with `calls`. Calls still failing after all rounds
        carry error {'message': 'rpc-retries-exhausted'} (treated as transport failures by callers).
        """
        if not calls:
            return []
        n = len(calls)
        final: list = [None] * n
        pending = list(range(n))
        for rnd in range(6):
            if not pending:
                break
            if rnd > 0:
                self.rotate()
                time.sleep(min(0.4 * rnd, 1.5))
                chunk_r = max(20, chunk // (2 ** min(rnd, 2)))
            else:
                chunk_r = chunk
            sub = [calls[i] for i in pending]
            parts = [(b, sub[b:b + chunk_r]) for b in range(0, len(sub), chunk_r)]
            sub_res: list = []
            if len(parts) == 1 and len(parts[0][1]) <= 25:
                sub_res = self._send_chunk(parts[0][0], parts[0][1])
            else:
                with ThreadPoolExecutor(max_workers=min(self.workers, len(parts))) as ex:
                    futs = [ex.submit(self._send_chunk, b, part) for b, part in parts]
                    for (b, part), f in zip(parts, futs):
                        try:
                            r = f.result()
                        except Exception as e:
                            r = [{"result": None, "error": {"message": f"worker-failed: {e}", "code": -32005}} for _ in part]
                        sub_res.extend(r)
            new_pending = []
            for k, i in enumerate(pending):
                r = sub_res[k] if k < len(sub_res) else None
                if r is not None and r.get("result") is not None:
                    final[i] = r
                elif r is not None and r.get("error") is not None and _is_transport_err(r.get("error")):
                    new_pending.append(i)  # rate limit / timeout / missing -> retry next round
                else:
                    final[i] = r if r is not None else {"result": None, "error": {"message": "missing-result", "code": -32005}}
            pending = new_pending
        for i in pending:
            final[i] = {"result": None, "error": {"message": "rpc-retries-exhausted", "code": -32005}}
        return final


# ---------------------------------------------------------------------------
# Token loading
# ---------------------------------------------------------------------------
def load_tokens(path: str, chain: str) -> list[dict]:
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    if isinstance(data, list):
        raw = data
    elif isinstance(data, dict) and chain in data:
        node = data[chain]
        raw = node.get("tokens", []) if isinstance(node, dict) else node
    else:
        raise ValueError(f"tokens file {path} has no entry for chain '{chain}'")
    toks, seen = [], set()
    for t in raw:
        addr = str(t["address"]).strip().lower()
        if not re.fullmatch(r"0x[0-9a-f]{40}", addr) or addr in seen:
            continue
        seen.add(addr)
        toks.append({
            "symbol": str(t.get("symbol", addr[:8])),
            "address": addr,
            "decimals": int(t.get("decimals", 18)),
            "anchor": bool(t.get("anchor", False)),
            "native": bool(t.get("native", False)),
        })
    return toks


# ---------------------------------------------------------------------------
# Pricing / pool math
# ---------------------------------------------------------------------------
def side_usd(p: dict, tok: str, prices: dict, decs: dict) -> float:
    """USD value of one side of a pool, using actual on-chain balances (V3) / reserves (V2)."""
    if tok not in prices:
        return 0.0
    raw = p["b0"] if tok == p["t0"] else p["b1"]
    return raw / 10 ** decs[tok] * prices[tok]


def derive_prices(pools: list[dict], anchors: set[str], decs: dict) -> dict:
    """Price tokens in USD by propagating from $1 stablecoin anchors through the deepest pools."""
    price = {a: 1.0 for a in anchors}
    while True:
        best: dict[str, tuple[float, float]] = {}
        for p in pools:
            if p["spot01"] is None or p["spot01"] <= 0 or not math.isfinite(p["spot01"]):
                continue
            for a, b, spot_ab in ((p["t0"], p["t1"], p["spot01"]), (p["t1"], p["t0"], p["spot10"])):
                if a in price and b not in price:
                    cand = price[a] / spot_ab  # spot_ab = units of b per 1 a
                    if not (cand > 0 and math.isfinite(cand)):
                        continue
                    score = side_usd(p, a, price, decs)
                    if b not in best or score > best[b][0]:
                        best[b] = (score, cand)
        if not best:
            break
        for b, (_, pr) in best.items():
            price[b] = pr
    return price


def pool_tvl_usd(p: dict, prices: dict, decs: dict) -> float:
    if p["t0"] not in prices or p["t1"] not in prices:
        return 0.0
    try:
        return side_usd(p, p["t0"], prices, decs) + side_usd(p, p["t1"], prices, decs)
    except Exception:
        return 0.0


# ---------------------------------------------------------------------------
# Cycle search
# ---------------------------------------------------------------------------
def build_graph(n: int, pools: list[dict], idx_of: dict):
    edges, out_edges = [], [[] for _ in range(n)]
    for pi, p in enumerate(pools):
        f = 1.0 - p["fee_pips"] / 1e6
        u, v = idx_of[p["t0"]], idx_of[p["t1"]]
        for a, b, spot in ((u, v, p["spot01"]), (v, u, p["spot10"])):
            if not (spot > 0 and math.isfinite(spot)):
                continue
            eid = len(edges)
            edges.append({"from": a, "to": b, "rate": spot * f, "pool": pi})
            out_edges[a].append(eid)
    return edges, out_edges


def spfa_negative_cycle(n: int, edges: list[dict], out_edges: list[list[int]]):
    """Classic SPFA negative-cycle detection on weights = -ln(rate)."""
    dist = [0.0] * n
    depth = [0] * n
    inq = [True] * n
    q = deque(range(n))
    relax, ops = 0, 0
    while q:
        u = q.popleft()
        inq[u] = False
        for eid in out_edges[u]:
            e = edges[eid]
            v = e["to"]
            w = -math.log(e["rate"])
            if dist[v] > dist[u] + w + 1e-12:
                dist[v] = dist[u] + w
                depth[v] = depth[u] + 1
                relax += 1
                ops += 1
                if depth[v] >= n or ops > 200000:
                    return True, relax
                if not inq[v]:
                    q.append(v)
                    inq[v] = True
    return False, relax


def enumerate_cycles(n: int, edges: list[dict], out_edges: list[list[int]], max_hops: int,
                     hard_limit: int = 300000):
    """Enumerate every simple cycle of 2..max_hops hops (each cycle rooted at its lowest token index).

    Returns ([(log_rate_sum, (edge_id, ...)), ...], truncated_flag).
    """
    logr = [math.log(e["rate"]) for e in edges]
    cycles = []
    truncated = False
    for s in range(n):
        stack = [(s, (), 1 << s, 0.0)]
        while stack:
            u, path, visited, acc = stack.pop()
            for eid in out_edges[u]:
                v = edges[eid]["to"]
                if v == s:
                    if not path:
                        continue
                    if len(path) == 1 and edges[path[0]]["pool"] == edges[eid]["pool"]:
                        continue  # 2-hop loop must use two different pools
                    cycles.append((acc + logr[eid], path + (eid,)))
                    if len(cycles) >= hard_limit:
                        return cycles, True
                elif v > s and not (visited >> v) & 1 and len(path) + 1 < max_hops:
                    stack.append((v, path + (eid,), visited | (1 << v), acc + logr[eid]))
    return cycles, truncated


# ---------------------------------------------------------------------------
# Local (fallback) quote math
# ---------------------------------------------------------------------------
def local_quote(p: dict, tin: str, amount_in: int) -> int:
    """Exact single-pool quote from the latest on-chain state (no tick crossing)."""
    if amount_in <= 0:
        return 0
    if p["kind"] == "v2":
        zero_for_one = tin == p["t0"]
        rin, rout = (p["r0"], p["r1"]) if zero_for_one else (p["r1"], p["r0"])
        if rin <= 0 or rout <= 0:
            return 0
        fee_bps = p["fee_pips"]  # 30
        a = amount_in * (10000 - fee_bps)
        return a * rout // (rin * 10000 + a)
    fee = p["fee_pips"]
    a = amount_in * (1_000_000 - fee) // 1_000_000
    L, sp = p["L"], p["sqrtP96"]
    if tin == p["t0"]:  # token0 -> token1: out = L*a*sqrtP^2 / (L + a*sqrtP), Q96-scaled
        den = Q96 * (L * Q96 + a * sp)
        return (L * a * sp * sp) // den if den > 0 else 0
    # token1 -> token0: out = a*L*sqrtP / (L*sqrtP^2 - a*sqrtP), Q96-scaled
    den = sp * (L * sp - a * Q96)
    return (L * a * Q96 * Q96) // den if den > 0 else 0


# ---------------------------------------------------------------------------
# Quoting engine
# ---------------------------------------------------------------------------
def quote_candidates(rpc: RpcClient, cands: list[dict], tokens: list[dict], pools: list[dict],
                     prices: dict, log=print) -> None:
    """Quote each candidate hop-by-hop; fills amounts_out_usd / gross_usd / methods in place."""
    for c in cands:
        start = c["start"]
        raw_in = int(c["trade_usd"] / prices[tokens[start]["address"]] * 10 ** tokens[start]["decimals"])
        c["raw_in"] = raw_in
        c["amounts"] = [raw_in]
        c["methods"] = []
        c["alive"] = raw_in > 0
        c["incomplete"] = False
    max_hops = max((len(c["hops"]) for c in cands), default=0)
    for h in range(max_hops):
        jobs, calls = [], []
        for ci, c in enumerate(cands):
            if not c["alive"] or h >= len(c["hops"]):
                continue
            hop = c["hops"][h]
            p = pools[hop["pool"]]
            amt = c["amounts"][-1]
            if amt <= 0:
                c["alive"] = False
                continue
            tin, tout = tokens[hop["from"]]["address"], tokens[hop["to"]]["address"]
            if p["kind"] == "v2" and p.get("router"):
                calls.append(rpc_call(p["router"], SIG_GET_AMOUNTS_OUT, ["uint256", "address[]"], [amt, [tin, tout]]))
                jobs.append((ci, "v2_onchain"))
            elif p["kind"] == "v3" and p.get("quoter_v2"):
                calls.append(rpc_call(p["quoter_v2"], SIG_Q2_SINGLE, ["(address,address,uint256,uint24,uint160)"],
                                      [(tin, tout, amt, p["fee_pips"], 0)]))
                jobs.append((ci, "v3_q2"))
            elif p["kind"] == "v3" and p.get("quoter_v1"):
                calls.append(rpc_call(p["quoter_v1"], SIG_Q1_SINGLE, ["address", "address", "uint24", "uint256", "uint160"],
                                      [tin, tout, p["fee_pips"], amt, 0]))
                jobs.append((ci, "v3_q1"))
            else:
                jobs.append((ci, "local"))
        res = rpc.batch_raw(calls, chunk=100) if calls else []
        it = iter(res)
        for ci, mode in jobs:
            c = cands[ci]
            hop = c["hops"][h]
            p = pools[hop["pool"]]
            amt = c["amounts"][-1]
            out, method = None, None
            rr = {}
            if mode != "local":
                rr = next(it, None) or {}
                raw_res, err = rr.get("result"), rr.get("error")
                if mode == "v2_onchain":
                    d = decode_result(["uint256[]"], raw_res)
                    if d and len(d[0]) >= 2:
                        out, method = int(d[0][-1]), "getAmountsOut"
                elif mode == "v3_q2":
                    d = decode_result(["uint256", "uint160", "uint32", "uint256"], raw_res)
                    if d:
                        out, method = int(d[0]), "QuoterV2"
                    elif is_revert(err):
                        # the quoter simulation reverted (e.g. no usable liquidity): route is not executable
                        out, method = 0, "QuoterV2(revert)"
                elif mode == "v3_q1":
                    d = decode_result(["uint256"], raw_res)
                    if d:
                        out, method = int(d[0]), "QuoterV1"
                    else:
                        rh = revert_hex(err)
                        d = decode_result(["uint256"], rh) if rh else None
                        if d:
                            out, method = int(d[0]), "QuoterV1(revert)"
                        elif is_revert(err):
                            out, method = 0, "QuoterV1(revert)"
            if out is None and mode != "local" and rr.get("result") is None:
                err = rr.get("error")
                if err is None or _is_transport_err(err):
                    # the RPC call itself failed (rate limit / timeout after all retries): quote is NOT trustworthy
                    c["incomplete"] = True
                    c["amounts"].append(0)
                    c["methods"].append("rpc-failed")
                    c["alive"] = False
                    continue
            if out is None:  # quoter not deployed / no return data -> reserve-implied fallback
                out = local_quote(p, tokens[hop["from"]]["address"], amt)
                method = ("v2" if p["kind"] == "v2" else "v3") + "-local(fallback)"
            out = int(out)
            if out <= 0:
                # an on-chain quote of 0 means there is no executable liquidity in that direction:
                # the route dies here (do not let the reserve-implied fallback invent output).
                c["amounts"].append(0)
                c["methods"].append(method)
                c["alive"] = False
                continue
            c["amounts"].append(out)
            c["methods"].append(method)


# ---------------------------------------------------------------------------
# Main per-chain pipeline
# ---------------------------------------------------------------------------
def _log_batch_errors(res: list, label: str, log):
    """Summarise non-result entries of a batch (reverts on slot0/decimals etc. are expected for some calls)."""
    bad = [r for r in res if not r or r.get("result") is None]
    if not bad:
        return
    msgs = {}
    for r in bad:
        e = (r or {}).get("error") or {}
        m = str(e.get("message", "missing"))[:70] if isinstance(e, dict) else str(e)[:70]
        msgs[m] = msgs.get(m, 0) + 1
    top = ", ".join(f"{v}x '{k}'" for k, v in sorted(msgs.items(), key=lambda kv: -kv[1])[:3])
    log(f"  {label}: {len(bad)}/{len(res)} calls returned no result ({top})")


def fee_label(p: dict) -> str:
    if p["kind"] == "v2":
        return p["short"]
    pips = p["fee_pips"]
    lbl = f"{pips/10000:g}%"
    return f"{p['short']} {lbl}"


def make_route(start: int, hops: list[dict], tokens: list[dict], pools: list[dict]) -> str:
    parts = [tokens[start]["symbol"]]
    for h in hops:
        parts.append(f"-[{fee_label(pools[h['pool']])}]-> {tokens[h['to']]['symbol']}")
    return " ".join(parts)


def run_chain(chain: str, args, started: float) -> dict:
    def log(msg: str):
        print(f"[+{time.time()-started:5.1f}s][{chain}] {msg}", file=sys.stderr, flush=True)

    cfg = CHAINS[chain]
    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    log(f"loading tokens from {args.tokens_file} (top={args.top})")
    tokens_all = load_tokens(args.tokens_file, chain)
    if args.top and args.top > 0:
        tokens_all = tokens_all[:args.top]
    if len(tokens_all) < 2:
        raise RuntimeError("need at least 2 tokens")

    rpc = RpcClient(chain, args.rpc, timeout=args.timeout, workers=args.workers, log=log)

    # ------------------------- round 1: header + token meta + factory lookups
    calls, tags = [], []

    def add(tag, call):
        tags.append(tag)
        calls.append(call)

    add(("hdr", "blockNumber"), ("eth_blockNumber", []))
    add(("hdr", "gasPrice"), ("eth_gasPrice", []))
    add(("hdr", "maxPrio"), ("eth_maxPriorityFeePerGas", []))
    add(("hdr", "block"), ("eth_getBlockByNumber", ["latest", False]))
    for ti, t in enumerate(tokens_all):
        add(("tok_dec", ti), rpc_call(t["address"], SIG_DECIMALS))
        add(("tok_sym", ti), rpc_call(t["address"], SIG_SYMBOL))

    pairs = [(i, j) for i in range(len(tokens_all)) for j in range(i + 1, len(tokens_all))]
    for (i, j) in pairs:
        a, b = tokens_all[i]["address"], tokens_all[j]["address"]
        for v in cfg["venues"]:
            if v["kind"] == "v2":
                add(("v2", v, i, j), rpc_call(v["factory"], SIG_GET_PAIR, ["address", "address"], [a, b]))
            else:
                for fee in v["fees"]:
                    add(("v3", v, i, j, fee), rpc_call(v["factory"], SIG_GET_POOL, ["address", "address", "uint24"], [a, b, fee]))
    log(f"round 1: {len(calls)} batched calls ({len(pairs)} pairs x venues + token meta)")
    res1 = rpc.batch_raw(calls, chunk=args.chunk)
    _log_batch_errors(res1, "round 1", log)

    # parse header
    hdr = {}
    for tag, rr in zip(tags, res1):
        if tag[0] == "hdr":
            hdr[tag[1]] = rr.get("result") if rr else None
    block_no = int(hdr["blockNumber"], 16) if hdr.get("blockNumber") else rpc.block
    block_obj = hdr.get("block") if isinstance(hdr.get("block"), dict) else None
    base_fee = int(block_obj["baseFeePerGas"], 16) if block_obj and block_obj.get("baseFeePerGas") else None
    node_gas_price = int(hdr["gasPrice"], 16) if hdr.get("gasPrice") else None
    max_prio = int(hdr["maxPrio"], 16) if hdr.get("maxPrio") else None
    if base_fee is None:
        base_fee = node_gas_price or GWEI
    if not max_prio:
        max_prio = max(0, (node_gas_price - base_fee)) if (node_gas_price and node_gas_price > base_fee) else int(cfg["default_priority_gwei"] * GWEI)
    gas_price_wei = base_fee + max_prio

    # parse token meta (verify the token is a contract, refresh decimals, keep config symbol on odd tokens)
    decimals, sym_chain, is_contract = {}, {}, {}
    for tag, rr in zip(tags, res1):
        if tag[0] == "tok_dec":
            ti = tag[1]
            d = decode_result(["uint256"], rr.get("result") if rr else None)
            if d is not None and 0 <= int(d[0]) <= 36:
                decimals[ti] = int(d[0])
                is_contract[ti] = True
        elif tag[0] == "tok_sym":
            ti = tag[1]
            raw = rr.get("result") if rr else None
            s = None
            if raw and raw != "0x":
                d = decode_result(["string"], raw)
                if d and d[0]:
                    s = d[0]
                else:
                    d = decode_result(["bytes32"], raw)
                    if d:
                        try:
                            s = d[0].rstrip(b"\x00").decode("utf-8")
                        except Exception:
                            s = None
            if s and s.isprintable():
                sym_chain[ti] = s
    tokens = []
    for ti, t in enumerate(tokens_all):
        if not is_contract.get(ti):
            log(f"  skip {t['symbol']} {t['address']}: decimals() failed (not a contract on {chain}?)")
            continue
        t = dict(t)
        cfg_sym = t["symbol"]
        if ti in sym_chain and sym_chain[ti].strip():
            onchain_sym = sym_chain[ti].encode("ascii", "ignore").decode().strip()
            if onchain_sym:
                t["symbol"] = onchain_sym[:16]
            else:
                t["symbol"] = cfg_sym  # non-ASCII on-chain symbol -> keep the ASCII config symbol
        t["decimals"] = decimals[ti]
        tokens.append(t)
    sym_seen = {}
    for t in tokens:  # disambiguate duplicate on-chain symbols (e.g. bridged vs native)
        s = t["symbol"]
        if s in sym_seen:
            sym_seen[s] += 1
            t["symbol"] = f"{s}#{sym_seen[s]}"
        else:
            sym_seen[s] = 1
    log(f"  verified {len(tokens)}/{len(tokens_all)} tokens as contracts on {chain}")

    # parse factory results -> candidate pools
    cand_pools = []
    for tag, rr in zip(tags, res1):
        if tag[0] == "v2":
            _, v, i, j = tag
            d = decode_result(["address"], rr.get("result") if rr else None)
            if d and d[0].lower() != ZERO:
                cand_pools.append({"kind": "v2", "venue": v["name"], "short": v["short"], "factory": v["factory"],
                                   "router": v["router"], "fee_pips": v["fee_bps"], "address": d[0].lower(),
                                   "i": i, "j": j})
        elif tag[0] == "v3":
            _, v, i, j, fee = tag
            d = decode_result(["address"], rr.get("result") if rr else None)
            if d and d[0].lower() != ZERO:
                cand_pools.append({"kind": "v3", "venue": v["name"], "short": v["short"], "factory": v["factory"],
                                   "router": None, "quoter_v2": v.get("quoter_v2"), "quoter_v1": v.get("quoter_v1"),
                                   "fee_pips": int(fee), "address": d[0].lower(), "i": i, "j": j})
    tok_ok = {t["address"] for t in tokens}
    cand_pools = [p for p in cand_pools if tokens_all[p["i"]]["address"] in tok_ok and tokens_all[p["j"]]["address"] in tok_ok]
    log(f"  factories returned {len(cand_pools)} pools")

    # ------------------------- round 2: reserves / slot0 + liquidity + V3 pool balances
    calls2, tags2 = [], []
    for pi, p in enumerate(cand_pools):
        if p["kind"] == "v2":
            calls2.append(rpc_call(p["address"], SIG_GET_RESERVES))
            tags2.append((pi, "res"))
        else:
            a = tokens_all[p["i"]]["address"]
            b = tokens_all[p["j"]]["address"]
            calls2.append(rpc_call(p["address"], SIG_SLOT0))
            tags2.append((pi, "slot0"))
            calls2.append(rpc_call(p["address"], SIG_LIQUIDITY))
            tags2.append((pi, "liq"))
            calls2.append(rpc_call(a, SIG_BALANCE_OF, ["address"], [p["address"]]))
            tags2.append((pi, "bal", a))
            calls2.append(rpc_call(b, SIG_BALANCE_OF, ["address"], [p["address"]]))
            tags2.append((pi, "bal", b))
    log(f"round 2: {len(calls2)} batched calls (reserves / slot0+liquidity+balances)")
    res2 = rpc.batch_raw(calls2, chunk=args.chunk) if calls2 else []
    _log_batch_errors(res2, "round 2", log)
    data2 = {}
    for tag, rr in zip(tags2, res2):
        key = tag if len(tag) != 3 else (tag[0], tag[1], tag[2])
        data2[key] = rr.get("result") if rr else None

    addr_of = {tokens_all[i]["address"]: tokens_all[i] for i in range(len(tokens_all))}
    decs_all = {t["address"]: t["decimals"] for t in tokens}

    pools = []
    for pi, p in enumerate(cand_pools):
        a = tokens_all[p["i"]]["address"]
        b = tokens_all[p["j"]]["address"]
        if a == b:
            continue
        t0, t1 = (a, b) if a < b else (b, a)
        d0, d1 = decimals[p["i"]], decimals[p["j"]]
        if t0 != a:  # swap decimals to match sorted token order
            d0, d1 = d1, d0
        q = {"kind": p["kind"], "venue": p["venue"], "short": p["short"], "address": p["address"],
             "factory": p["factory"], "router": p.get("router"), "quoter_v2": p.get("quoter_v2"),
             "quoter_v1": p.get("quoter_v1"), "fee_pips": p["fee_pips"], "t0": t0, "t1": t1,
             "dec0": d0, "dec1": d1}
        if p["kind"] == "v2":
            d = decode_result(["uint112", "uint112", "uint32"], data2.get((pi, "res")))
            if not d:
                continue
            r0, r1 = int(d[0]), int(d[1])
            if r0 <= 0 or r1 <= 0:
                continue
            q["r0"], q["r1"], q["b0"], q["b1"] = r0, r1, r0, r1
            spot = (r1 / 10 ** d1) / (r0 / 10 ** d0)
        else:
            d = decode_result(["uint160", "int24", "uint16", "uint16", "uint16", "uint8", "bool"], data2.get((pi, "slot0")))
            dl = decode_result(["uint128"], data2.get((pi, "liq")))
            if not d or not dl:
                continue
            sqrtP96, L = int(d[0]), int(dl[0])
            if sqrtP96 <= 0 or L <= 0:
                continue
            bal_a = decode_result(["uint256"], data2.get((pi, "bal", a)))
            bal_b = decode_result(["uint256"], data2.get((pi, "bal", b)))
            if not bal_a or not bal_b:
                continue
            ba, bb = int(bal_a[0]), int(bal_b[0])
            q["b0"], q["b1"] = (ba, bb) if t0 == a else (bb, ba)
            sqrtP = sqrtP96 / Q96
            q["sqrtP96"], q["sqrtP"], q["L"], q["tick"] = sqrtP96, sqrtP, L, int(d[1])
            spot = sqrtP * sqrtP * 10 ** (d0 - d1)
        if not (spot > 0 and math.isfinite(spot)):
            continue
        q["spot01"], q["spot10"] = spot, 1.0 / spot
        pools.append(q)
    log(f"  {len(pools)} pools with live state (reserves / in-range liquidity)")

    # ------------------------- pricing pass 1 + liquidity / price-sanity filters
    anchors = {t["address"] for t in tokens if t["anchor"]}
    prices = derive_prices(pools, anchors, decs_all)
    n_state = len(pools)
    for p in pools:
        p["tvl_usd"] = pool_tvl_usd(p, prices, decs_all)
    pools = [p for p in pools if p["tvl_usd"] >= args.min_liquidity_usd]
    n_liq = len(pools)
    prices = derive_prices(pools, anchors, decs_all)  # re-price on filtered graph
    max_dev = args.max_spot_deviation
    if max_dev and max_dev > 1.0:
        sane = []
        for p in pools:
            p0, p1 = prices.get(p["t0"]), prices.get(p["t1"])
            if not p0 or not p1:
                sane.append(p)
                continue
            ratio = p["spot01"] * p1 / p0  # implied token0 price / derived token0 price
            if 1.0 / max_dev <= ratio <= max_dev:
                sane.append(p)
        pools = sane
        prices = derive_prices(pools, anchors, decs_all)
        for p in pools:
            p["tvl_usd"] = pool_tvl_usd(p, prices, decs_all)
    n_sane = len(pools)
    tokens = [t for t in tokens if t["address"] in prices]
    tok_addr = {t["address"] for t in tokens}
    pools = [p for p in pools if p["t0"] in tok_addr and p["t1"] in tok_addr]
    log(f"  pools: {n_state} with state -> {n_liq} >= ${args.min_liquidity_usd:,.0f} TVL -> {n_sane} within {max_dev}x of derived price -> {len(pools)} usable; {len(tokens)} priced tokens")

    native_sym = cfg["native"]
    native_tok = next((t for t in tokens if t.get("native") or t["symbol"] == native_sym), None)
    native_price = prices.get(native_tok["address"]) if native_tok else None
    if native_price is None:
        log("  WARNING: native token (WETH) has no derived USD price; gas cost will be reported as 0")
        native_price = 0.0
    by_venue = {}
    for p in pools:
        by_venue[p["venue"]] = by_venue.get(p["venue"], 0) + 1

    # ------------------------- graph + cycle search
    idx_of = {t["address"]: i for i, t in enumerate(tokens)}
    n = len(tokens)
    edges, out_edges = build_graph(n, pools, idx_of)
    spfa_neg, spfa_relax = spfa_negative_cycle(n, edges, out_edges)
    log(f"graph: {n} tokens, {len(edges)} directed edges; SPFA negative cycle={spfa_neg} (relax={spfa_relax})")
    t_cyc = time.time()
    cycles, truncated = enumerate_cycles(n, edges, out_edges, args.hops)
    cycles.sort(key=lambda x: -x[0])
    spot_profitable = sum(1 for lr, _ in cycles if lr > 1e-12)
    log(f"cycles: {len(cycles)} simple cycles with <= {args.hops} hops in {time.time()-t_cyc:.2f}s "
        f"({spot_profitable} spot-profitable after fees){' [TRUNCATED]' if truncated else ''}")

    # ------------------------- candidates -> hops (with pool-family diversity cap)
    cands = []
    log_sorted = sorted(cycles, key=lambda x: -x[0])
    cap = args.pool_family_cap if args.pool_family_cap > 0 else max(2, args.max_quotes // 5)
    pool_use: dict[int, int] = {}
    chosen = []
    for lograte, eids in log_sorted:
        if len(chosen) >= args.max_quotes:
            break
        pset = {edges[eid]["pool"] for eid in eids}
        if any(pool_use.get(pi, 0) >= cap for pi in pset):
            continue  # this pool family already has `cap` candidates; let other loops through
        for pi in pset:
            pool_use[pi] = pool_use.get(pi, 0) + 1
        chosen.append((lograte, eids))
    cands = []
    for lograte, eids in chosen:
        nodes = [edges[eid]["from"] for eid in eids]
        # rotate to start at the highest-priced token of the loop
        sp = max(range(len(nodes)), key=lambda k: prices.get(tokens[nodes[k]]["address"], 0.0))
        eids_r = tuple(eids[sp:] + eids[:sp])
        start = edges[eids_r[0]]["from"]
        hops = []
        for eid in eids_r:
            e = edges[eid]
            hops.append({"from": e["from"], "to": e["to"], "pool": e["pool"], "rate": e["rate"]})
        cand = {"spot_lograte": lograte, "spot_rate": math.exp(min(lograte, 50.0)), "start": start,
                "hops": hops, "trade_usd": args.trade_usd}
        cand["route"] = make_route(start, hops, tokens, pools)
        cand["pool_addrs"] = [pools[h["pool"]]["address"] for h in hops]
        cands.append(cand)

    if cands:
        log(f"quoting {len(cands)} candidate cycles (trade size ${args.trade_usd:,.0f}, hop-by-hop on-chain + fallback)")
        tq = time.time()
        quote_candidates(rpc, cands, tokens, pools, prices, log)
        log(f"  quoting done in {time.time()-tq:.1f}s")
        # refresh block after quoting so the report is anchored to the post-quote head
        try:
            bn = rpc.batch_raw([("eth_blockNumber", [])], chunk=10)
            if bn and bn[0] and bn[0].get("result"):
                block_no = int(bn[0]["result"], 16)
        except Exception:
            pass

    # ------------------------- scoring
    results = []
    incomplete = 0
    for c in cands:
        if c.get("incomplete"):
            incomplete += 1
            continue  # RPC quote failed after retries -> exclude rather than report a bogus number
        hops = c["hops"]
        n_hops = len(hops)
        start_tok = tokens[c["start"]]
        out_raw = c["amounts"][-1] if len(c["amounts"]) == n_hops + 1 else 0
        out_human = out_raw / 10 ** start_tok["decimals"]
        out_usd = out_human * prices[start_tok["address"]]
        gross_usd = out_usd - args.trade_usd
        gross_bps = gross_usd / args.trade_usd * 1e4 if args.trade_usd else 0.0
        gas_units = args.gas_per_hop * n_hops
        gas_usd = gas_units * gas_price_wei / 1e18 * native_price
        net_usd = gross_usd - gas_usd
        net_bps = net_usd / args.trade_usd * 1e4 if args.trade_usd else 0.0
        modes = c["methods"]
        onchain = sum(1 for m in modes if not m.endswith("(fallback)"))
        quote_mode = "onchain" if onchain == len(modes) else ("fallback" if onchain == 0 else "mixed")
        results.append({
            "route": c["route"],
            "hops": n_hops,
            "start_token": start_tok["symbol"],
            "trade_usd": round(args.trade_usd, 2),
            "amount_out": out_human,
            "spot_rate": c["spot_rate"],
            "spot_edge_pct": (c["spot_rate"] - 1.0) * 100.0,
            "out_usd": out_usd,
            "gross_usd": gross_usd,
            "gross_bps": gross_bps,
            "gas_units": gas_units,
            "gas_usd": gas_usd,
            "net_usd": net_usd,
            "net_bps": net_bps,
            "quote_mode": quote_mode,
            "quote_methods": modes,
            "pool_addresses": c["pool_addrs"],
            "fees_pips": [pools[h["pool"]]["fee_pips"] for h in hops],
            "venues": [pools[h["pool"]]["venue"] for h in hops],
        })
    results.sort(key=lambda r: (-r["net_usd"], -r["gross_usd"]))
    for i, r in enumerate(results, 1):
        r["rank"] = i

    profitable = [r for r in results if r["net_usd"] >= args.min_profit_usd]
    best_gross = max(results, key=lambda r: r["gross_usd"]) if results else None
    best_net = max(results, key=lambda r: r["net_usd"]) if results else None

    report = {
        "meta": {
            "scanner": "arb_scanner.py",
            "chain": chain,
            "chain_id": cfg["chain_id"],
            "block_number": block_no,
            "timestamp_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "rpc_host": mask_url(rpc.url),
            "read_only": True,
            "params": {
                "top": args.top, "hops": args.hops, "min_profit_usd": args.min_profit_usd,
                "trade_usd": args.trade_usd, "min_liquidity_usd": args.min_liquidity_usd,
                "max_spot_deviation": args.max_spot_deviation,
                "max_quotes": args.max_quotes, "pool_family_cap": cap, "gas_per_hop": args.gas_per_hop,
                "tokens_file": os.path.abspath(args.tokens_file),
            },
            "venues": [{"name": v["name"], "kind": v["kind"], "factory": v["factory"],
                        "fees": v.get("fees", [v.get("fee_bps")])} for v in cfg["venues"]],
        },
        "tokens": [{"symbol": t["symbol"], "address": t["address"], "decimals": t["decimals"],
                    "price_usd": prices.get(t["address"]), "anchor": t["anchor"]} for t in tokens],
        "pools": {"discovered": len(cand_pools), "with_state": len(pools), "by_venue": by_venue},
        "graph": {"tokens": n, "directed_edges": len(edges)},
        "gas": {
            "base_fee_gwei": base_fee / GWEI, "priority_fee_gwei": max_prio / GWEI,
            "gas_price_gwei": gas_price_wei / GWEI, "gas_per_hop": args.gas_per_hop,
            "native_symbol": native_sym, "native_price_usd": native_price,
            "gas_cost_usd_per_hop": args.gas_per_hop * gas_price_wei / 1e18 * native_price,
        },
        "cycles": {
            "max_hops": args.hops, "enumerated_total": len(cycles), "truncated": truncated,
            "spot_profitable": spot_profitable, "spfa_negative_cycle": spfa_neg,
            "quoted": len(results), "incomplete_quotes": incomplete,
        },
        "summary": {
            "min_profit_usd": args.min_profit_usd,
            "profitable_count": len(profitable),
            "best_gross_usd": best_gross["gross_usd"] if best_gross else None,
            "best_gross_route": best_gross["route"] if best_gross else None,
            "best_net_usd": best_net["net_usd"] if best_net else None,
            "best_net_route": best_net["route"] if best_net else None,
        },
        "profitable": profitable,
        "top_candidates": results[:max(args.show_top, 0)] if args.show_top > 0 else results,
    }
    os.makedirs(args.out_dir, exist_ok=True)
    out_path = os.path.join(args.out_dir, f"arb_{chain}_{ts}.json")
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    report["_out_path"] = out_path

    # ------------------------- console output
    print()
    print(f"=== {chain}  block {block_no}  rpc {mask_url(rpc.url)} ===")
    print(f"tokens={len(tokens)}  pools: discovered={len(cand_pools)} kept={len(pools)} {by_venue}  edges={len(edges)}")
    print(f"gas: baseFee={base_fee/GWEI:.4f} gwei + priority={max_prio/GWEI:.4f} gwei -> ${report['gas']['gas_cost_usd_per_hop']:.3f}/hop "
          f"({args.gas_per_hop:,} gas/hop; gas charged per hop; {native_sym}=${native_price:,.2f})")
    print(f"cycles: enumerated={len(cycles)}  spot-profitable={spot_profitable}  quoted={len(results)}"
          f"{f'  (excluded {incomplete} incomplete quotes)' if incomplete else ''}  "
          f"SPFA negative-cycle={spfa_neg}  truncated={truncated}")

    def print_table(title: str, rows: list[dict]):
        print(f"\n{title}")
        if not rows:
            print("  (none)")
            return
        hdr = f"{'#':>2} {'route':<62} {'h':>1} {'spot%':>8} {'in$':>9} {'out$':>11} {'gross$':>9} {'gas$':>7} {'net$':>9} {'net bps':>8} {'quote':<9}"
        print(hdr)
        print("-" * len(hdr))
        for r in rows:
            route = r["route"] if len(r["route"]) <= 62 else r["route"][:59] + "..."
            print(f"{r['rank']:>2} {route:<62} {r['hops']:>1} {r['spot_edge_pct']:>8.3f} {r['trade_usd']:>9,.0f} {r['out_usd']:>11,.2f} "
                  f"{r['gross_usd']:>9,.3f} {r['gas_usd']:>7,.3f} {r['net_usd']:>9,.3f} {r['net_bps']:>8,.1f} {r['quote_mode']:<9}")

    print_table(f"PROFITABLE (net >= ${args.min_profit_usd:g}): {len(profitable)}", profitable)
    if args.show_top > 0:
        top_rows = results[:args.show_top]
        label = "TOP CANDIDATES (best net first, regardless of threshold)"
        print_table(label, top_rows)
        for r in top_rows[:3]:
            print(f"  #{r['rank']} methods: {r['quote_methods']}")
    if best_gross:
        print(f"\nbest gross: ${best_gross['gross_usd']:+,.3f} ({best_gross['gross_bps']:+,.1f} bps)  {best_gross['route']}")
        print(f"best net  : ${best_net['net_usd']:+,.3f} ({best_net['net_bps']:+,.1f} bps)  after ${best_net['gas_usd']:,.3f} gas")
    if truncated:
        print("NOTE: cycle enumeration hit the hard limit; results cover only the first cycles found.")
    print(f"json -> {out_path}")
    return report


def main(argv=None):
    ap = argparse.ArgumentParser(description="Read-only multi-hop DEX arbitrage scanner (Uniswap V2/V3, SushiSwap V2) on Ethereum, Base and Arbitrum.")
    ap.add_argument("--chain", default="ethereum", choices=["ethereum", "base", "arbitrum", "optimism", "polygon", "bsc", "avalanche", "all"], help="chain to scan (default: ethereum)")
    ap.add_argument("--min-profit-usd", type=float, default=5.0, help="minimum net profit in USD to report as profitable (default: 5)")
    ap.add_argument("--hops", type=int, default=3, choices=[2, 3, 4], help="maximum hops in a cycle (default: 3)")
    ap.add_argument("--top", type=int, default=30, help="number of tokens to take from tokens.json (default: 30; 0 = all)")
    ap.add_argument("--tokens-file", default=os.path.join(SCRIPT_DIR, "tokens.json"), help="path to tokens JSON (default: ./tokens.json)")
    ap.add_argument("--trade-usd", type=float, default=1000.0, help="trade size in USD used for quoting (default: 1000)")
    ap.add_argument("--min-liquidity-usd", type=float, default=10000.0, help="drop pools whose on-chain balances are worth less than this (default: 10000)")
    ap.add_argument("--max-spot-deviation", type=float, default=3.0, help="drop pools whose spot price deviates more than this factor from the derived USD price (default: 3; 0 disables)")
    ap.add_argument("--max-quotes", type=int, default=30, help="max spot-ranked cycles to quote (default: 30)")
    ap.add_argument("--pool-family-cap", type=int, default=0, help="max quoted candidates sharing one pool (default: 0 = auto max(2, max_quotes//5))")
    ap.add_argument("--gas-per-hop", type=int, default=250000, help="gas units assumed per hop (default: 250000)")
    ap.add_argument("--show-top", type=int, default=8, help="rows in the 'top candidates' table regardless of threshold (default: 8)")
    ap.add_argument("--rpc", default=None, help="override RPC URL (otherwise resolved from secrets file / public endpoints)")
    ap.add_argument("--out-dir", default=os.path.join(SCRIPT_DIR, "out"), help="directory for JSON results (default: ./out)")
    ap.add_argument("--timeout", type=float, default=60.0, help="HTTP timeout seconds (default: 60)")
    ap.add_argument("--workers", type=int, default=4, help="parallel batch chunks (default: 4)")
    ap.add_argument("--chunk", type=int, default=100, help="max JSON-RPC calls per batch request (default: 100)")
    args = ap.parse_args(argv)

    started = time.time()
    chains = ["ethereum", "base", "arbitrum", "optimism", "polygon", "bsc", "avalanche"] if args.chain == "all" else [args.chain]
    reports = []
    for ch in chains:
        try:
            reports.append(run_chain(ch, args, started))
        except Exception as e:
            print(f"[{ch}] ERROR: {type(e).__name__}: {e}", file=sys.stderr, flush=True)
            if args.chain != "all":
                raise
    if not reports:
        return 1
    print(f"\ndone in {time.time()-started:.1f}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
