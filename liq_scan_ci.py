#!/usr/bin/env python3
"""
liq_scan.py -- Morpho Blue liquidation-risk scanner (long-tail runner #2, Part A).

READ-ONLY: public Morpho Read API + JSON-RPC eth_call (no transactions, no keys, no approvals).

Data flow
  1. GET https://api.morpho.org/v0/blue/markets?chain_id=..&listed=true   (market config: immutable params)
  2. GET /v0/blue/markets/{chain}:{market}/state                         (supply/borrow totals)
     GET /v0/tokens/{chain}:{addr}  and  /v0/tokens/{chain}:{addr}/price (decimals, USD price)
     -> keep markets with supply_usd >= --min-size and borrow_usd > 0, sort by supply_usd desc, top --max-markets
  3. GET /v0/blue/markets/{chain}:{market}/borrow-positions?limit=1000   (every borrower, paginated)
     -> HF = collateral_usd * (lltv_wad/1e18) / borrow_usd
  4. Candidates: HF < --hf (--hf 1.05).  HF < 1 => liquidatable now.
     LIF (liquidation incentive factor) = min(1.15, 1 / (1 - 0.3 * (1 - lltv)))   [Morpho Blue MathLib]
     gross profit ~= repay_usd * (LIF - 1), repay_usd = min(borrow_usd, collateral_usd / LIF)
     net profit   ~= gross - gas_cost_usd (gas_units * eth_gasPrice * native_usd)
  5. --verify-top K candidates: eth_call
       Morpho.idToMarketParams(id) -> recompute keccak(abi.encode(params)) == id, compare with API config
       Morpho.position(id, borrower) -> collateral / borrowShares match the API row
       oracle.price() -> re-compute HF at oracle price (on-chain borrow assets from market(id) totals)
       Morpho.market(id) -> on-chain totals
  6. Writes out/liq_<ts>.json and prints a table.

Usage:
    python liq_scan.py --chains ethereum,base,arbitrum --min-size 10000 --hf 1.05
    python liq_scan.py --min-size 100000 --hf 1.02 --max-markets 10 --verify-top 2
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

try:
    from eth_hash.auto import keccak
except Exception:  # pragma: no cover
    from Crypto.Hash import keccak as _k

    def keccak(data: bytes) -> bytes:  # type: ignore
        h = _k.new(digest_bits=256)
        h.update(data)
        return h.digest()

UA = "longtail-liq-scan/1.0 (read-only)"
API_BASE = "https://api.morpho.org"
# Morpho Blue singleton: same address on Ethereum/Base, different on Arbitrum
# (verified via eth_getCode + morpho-blue-subgraph networks.json).
MORPHO_BLUE = {
    "ethereum": "0xBBBBBbbBBb9cC5e90e3b3Af64bdAF62C37EEFFCb",
    "base": "0xBBBBBbbBBb9cC5e90e3b3Af64bdAF62C37EEFFCb",
    "arbitrum": "0x6c247b1F6182318877311737BaC0844bAa518F5e",
}
WAD = 10**18
ORACLE_PRICE_SCALE = 10**36
VIRTUAL_SHARES = 10**6
VIRTUAL_ASSETS = 1
LIF_CURSOR = 0.3
MAX_LIF = 1.15
DEFAULT_GAS_UNITS = 450_000

CHAINS = {
    "ethereum": {
        "chain_id": 1,
        "rpcs": ["https://ethereum-rpc.publicnode.com", "https://rpc.flashbots.net", "https://eth.drpc.org"],
        "wrapped_native": "0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2",
    },
    "base": {
        "chain_id": 8453,
        "rpcs": ["https://base-rpc.publicnode.com", "https://base.drpc.org"],
        "wrapped_native": "0x4200000000000000000000000000000000000006",
    },
    "arbitrum": {
        "chain_id": 42161,
        "rpcs": ["https://public-arb-mainnet.fastnode.io", "https://arbitrum.drpc.org"],
        "wrapped_native": "0x82aF49447D8a07e3bd95BD0d56f35241523fBab1",
    },
}

# function selectors (keccak4)
SEL_ID_TO_MARKET_PARAMS = "0x" + keccak(b"idToMarketParams(bytes32)").hex()[:8]
SEL_MARKET = "0x" + keccak(b"market(bytes32)").hex()[:8]
SEL_POSITION = "0x" + keccak(b"position(bytes32,address)").hex()[:8]
SEL_ORACLE_PRICE = "0x" + keccak(b"price()").hex()[:8]


class ApiError(RuntimeError):
    def __init__(self, msg: str, status: int | None = None):
        super().__init__(msg)
        self.status = status


# --------------------------------------------------------------------------- HTTP helpers
def http_json(url: str, *, method: str = "GET", body: dict | None = None, timeout: float = 15.0,
              retries: int = 6) -> dict:
    """HTTP JSON with retries/backoff on 429/5xx/transport errors. Raises ApiError on 4xx (except 429)."""
    headers = {"Accept": "application/json", "User-Agent": UA}
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    last: Exception | None = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, data=data, headers=headers, method=method)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read().decode())
        except urllib.error.HTTPError as e:
            raw = ""
            try:
                raw = e.read().decode(errors="replace")[:200]
            except Exception:
                pass
            last = ApiError(f"HTTP {e.code} {raw}", e.code)
            if e.code == 429 or e.code >= 500:
                ra = e.headers.get("Retry-After") if e.headers else None
                try:
                    delay = float(ra) if ra else min(0.4 * (2 ** attempt), 5.0)
                except Exception:
                    delay = min(0.4 * (2 ** attempt), 5.0)
                time.sleep(min(delay, 8.0))
                continue
            raise ApiError(f"HTTP {e.code} {raw}", e.code)
        except Exception as e:  # timeout / connection reset / json
            last = e
            time.sleep(min(0.4 * (2 ** attempt), 4.0))
    # keep the URL short and put the root cause last so callers truncating the head still see it
    short = url.split("?")[0]
    raise ApiError(f"request failed after {retries} tries ({short}): {type(last).__name__}: {last}")


def api_get(path: str, params: dict | None = None) -> dict:
    q = ""
    if params:
        items = [(k, v) for k, v in params.items() if v is not None]
        if items:
            q = "?" + urllib.parse.urlencode(items)
    return http_json(API_BASE + path + q)


# --------------------------------------------------------------------------- JSON-RPC helpers
class RpcError(RuntimeError):
    pass


class _NodeError(Exception):
    pass


class _RotateError(Exception):
    pass


def _rpc_post(url: str, payload: dict, timeout: float = 25.0) -> dict:
    req = urllib.request.Request(
        url, data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json", "Accept": "application/json", "User-Agent": UA},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        body = ""
        try:
            body = e.read().decode(errors="replace")
        except Exception:
            pass
        msg = None
        try:
            err = json.loads(body).get("error")
            if isinstance(err, dict):
                msg = str(err.get("message") or err)
        except Exception:
            pass
        msg = msg or body[:180] or str(e)
        low = msg.lower()
        if e.code == 429 or "archive" in low or "personal token" in low or "rate limit" in low:
            raise _RotateError(f"HTTP {e.code}: {msg[:160]}")
        raise _NodeError(f"HTTP {e.code}: {msg[:180]}")


def rpc_call(rpcs: list[str], method: str, params: list, retries: int = 3) -> object:
    last: Exception | None = None
    for attempt in range(retries):
        for url in rpcs:
            try:
                res = _rpc_post(url, {"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
                if "error" in res:
                    err = res["error"]
                    msg = err.get("message", str(err)) if isinstance(err, dict) else str(err)
                    low = msg.lower()
                    if "archive" in low or "personal token" in low or "rate limit" in low:
                        last = _RotateError(f"{url}: {msg[:140]}")
                        continue
                    raise _NodeError(msg)
                return res.get("result")
            except _NodeError:
                raise
            except (_RotateError, Exception) as e:  # transport / TLS / HTTP
                last = e
        time.sleep(0.5 * (attempt + 1))
    raise RpcError(str(last))


def eth_call(rpcs: list[str], to: str, data: str) -> str:
    res = rpc_call(rpcs, "eth_call", [{"to": to, "data": data}, "latest"])
    if not isinstance(res, str) or not res.startswith("0x"):
        raise RpcError(f"bad eth_call result: {str(res)[:120]}")
    return res


def words_of(hex_data: str) -> list[int]:
    raw = hex_data[2:] if hex_data.startswith("0x") else hex_data
    return [int(raw[i:i + 64], 16) for i in range(0, len(raw), 64) if len(raw[i:i + 64]) == 64]


def addr_word(w: int) -> str:
    return "0x" + f"{w & ((1 << 160) - 1):040x}"


# --------------------------------------------------------------------------- Morpho math
def liquidation_incentive_factor(lltv: float) -> float:
    """Morpho Blue MathLib.liquidationIncentiveFactor: min(1.15, 1 / (1 - 0.3*(1-lltv)))."""
    return min(MAX_LIF, 1.0 / (1.0 - LIF_CURSOR * (1.0 - lltv)))


def expected_borrow_assets(borrow_shares: int, total_borrow_assets: int, total_borrow_shares: int) -> int:
    """Morpho Blue SharesMathLib.toAssetsUp (virtual assets 1, virtual shares 1e6)."""
    return (borrow_shares * (total_borrow_assets + VIRTUAL_ASSETS) + (total_borrow_shares + VIRTUAL_SHARES) - 1) // (
        total_borrow_shares + VIRTUAL_SHARES)


# --------------------------------------------------------------------------- scanner
class Scanner:
    def __init__(self, args):
        self.args = args
        self.lock = threading.Lock()
        self.meta: dict[tuple[int, str], dict | None] = {}
        self.price: dict[tuple[int, str], float | None] = {}
        self.gas_info: dict[str, dict | None] = {}
        self.errors: list[str] = []

    # ---- metadata fetchers (deduped up-front, but cached anyway)
    def fetch_token(self, cid: int, addr: str) -> dict | None:
        key = (cid, addr.lower())
        try:
            d = api_get(f"/v0/tokens/{cid}:{addr}")["data"]
            return {"symbol": d.get("symbol"), "decimals": int(d["decimals"]), "address": d.get("address", addr)}
        except ApiError as e:
            with self.lock:
                self.errors.append(f"token {cid}:{addr} {e}")
            return None

    def fetch_price(self, cid: int, addr: str) -> float | None:
        try:
            d = api_get(f"/v0/tokens/{cid}:{addr}/price")["data"]
            p = d.get("price")
            return float(p) if p is not None else None
        except ApiError as e:
            if e.status != 404:
                with self.lock:
                    self.errors.append(f"price {cid}:{addr} {e}")
            return None

    # ---- main pipeline
    def run(self) -> dict:
        args = self.args
        chains = args.chain_names
        listed = None if args.include_unlisted else "true"
        started = time.time()
        stage: dict[str, float] = {}

        # 1) list markets
        raw_markets: list[dict] = []
        for chain in chains:
            cid = CHAINS[chain]["chain_id"]
            cursor, pages = None, 0
            while True:
                params = {"chain_id": cid, "limit": 1000, "cursor": cursor}
                if listed is not None:
                    params["listed"] = listed
                try:
                    d = api_get("/v0/blue/markets", params)
                except ApiError as e:
                    self.errors.append(f"list markets {chain}: {e}")
                    break
                raw_markets.extend(d.get("data") or [])
                cursor = d.get("cursor")
                pages += 1
                if not cursor or pages >= 50:
                    break
        markets = []
        for m in raw_markets:
            m = dict(m)
            m["chain"] = next((c for c, v in CHAINS.items() if v["chain_id"] == m["chain_id"]), str(m["chain_id"]))
            m["selector"] = f"{m['chain_id']}:{m['market_id']}"
            markets.append(m)
        stage["list_markets"] = round(time.time() - started, 2)
        n_listed = len(markets)
        if args.verbose:
            print(f"[liq] listed markets fetched: {n_listed} ({', '.join(f'{c}:{sum(1 for m in markets if m['chain']==c)}' for c in chains)})", file=sys.stderr)

        # 2) token metadata + prices for every involved token (unique)
        tokens = sorted({(m["chain_id"], m["loan_token"].lower()) for m in markets} |
                        {(m["chain_id"], m["collateral_token"].lower()) for m in markets})
        # keep original-cased address for API path
        orig_addr = {}
        for m in markets:
            orig_addr[(m["chain_id"], m["loan_token"].lower())] = m["loan_token"]
            orig_addr[(m["chain_id"], m["collateral_token"].lower())] = m["collateral_token"]
        with ThreadPoolExecutor(max_workers=args.workers) as ex:
            fut_meta = {ex.submit(self.fetch_token, cid, orig_addr[(cid, a)]): (cid, a) for cid, a in tokens}
            fut_px = {ex.submit(self.fetch_price, cid, orig_addr[(cid, a)]): (cid, a) for cid, a in tokens}
            for f in as_completed(fut_meta):
                self.meta[fut_meta[f]] = f.result()
            for f in as_completed(fut_px):
                self.price[fut_px[f]] = f.result()
        stage["tokens"] = round(time.time() - started - stage["list_markets"], 2)
        if args.verbose:
            print(f"[liq] tokens: {len(tokens)} metadata, {sum(1 for v in self.price.values() if v is not None)} priced", file=sys.stderr)
        t_states = time.time()

        # 3) states for all listed markets -> supply/borrow USD
        def state_job(m):
            try:
                st = api_get(f"/v0/blue/markets/{m['selector']}/state")["data"]
                return m["selector"], st, None
            except ApiError as e:
                return m["selector"], None, str(e)

        states: dict[str, dict] = {}
        with ThreadPoolExecutor(max_workers=args.workers) as ex:
            futs = [ex.submit(state_job, m) for m in markets]
            for f in as_completed(futs):
                sel, st, err = f.result()
                if st is not None:
                    states[sel] = st
                elif err:
                    with self.lock:
                        self.errors.append(f"state {sel}: {err[:160]}")

        enriched = []
        for m in markets:
            st = states.get(m["selector"])
            if not st:
                continue
            cid = m["chain_id"]
            loan_meta = self.meta.get((cid, m["loan_token"].lower()))
            coll_meta = self.meta.get((cid, m["collateral_token"].lower()))
            loan_px = self.price.get((cid, m["loan_token"].lower()))
            coll_px = self.price.get((cid, m["collateral_token"].lower()))
            if not loan_meta or not coll_meta or loan_px is None or coll_px is None:
                continue
            lltv_wad = int(m["lltv_wad"])
            lltv = lltv_wad / WAD
            supply_raw = int(st["total_supply_assets"])
            borrow_raw = int(st["total_borrow_assets"])
            loan_dec, coll_dec = loan_meta["decimals"], coll_meta["decimals"]
            supply_usd = supply_raw / (10 ** loan_dec) * loan_px
            borrow_usd_m = borrow_raw / (10 ** loan_dec) * loan_px
            enriched.append({
                **m,
                "lltv": lltv,
                "lltv_wad": lltv_wad,
                "loan_symbol": loan_meta["symbol"], "loan_decimals": loan_dec, "loan_price_usd": loan_px,
                "coll_symbol": coll_meta["symbol"], "coll_decimals": coll_dec, "coll_price_usd": coll_px,
                "state_supply_raw": supply_raw, "state_borrow_raw": borrow_raw,
                "state_last_indexed_block": st.get("last_indexed_block"),
                "supply_usd": supply_usd, "borrow_usd": borrow_usd_m,
                "lif": liquidation_incentive_factor(lltv),
            })
        priced = len(enriched)
        above = [m for m in enriched if m["supply_usd"] >= args.min_size and m["borrow_usd"] > 0]
        above.sort(key=lambda m: m["supply_usd"], reverse=True)
        selected = above[: args.max_markets]
        stage["states_and_sizing"] = round(time.time() - t_states, 2)
        if args.verbose:
            print(f"[liq] priced={priced} supply>=${args.min_size:,.0f}&borrow>0: {len(above)}; scanning top {len(selected)}", file=sys.stderr)

        # gas estimates per chain
        for chain in chains:
            if any(m["chain"] == chain for m in selected):
                self.gas_info[chain] = self._gas_info(chain)

        # 4) borrow positions -> HF (markets fetched in parallel; pages sequential within a market)
        candidates: list[dict] = []
        market_rows: list[dict] = []
        positions_scanned = 0
        truncated: list[str] = []
        t_pos = time.time()
        pos_results: dict[str, tuple] = {}
        if selected:
            with ThreadPoolExecutor(max_workers=max(1, min(args.pos_workers, len(selected)))) as ex:
                futs = {ex.submit(self._fetch_positions, m, CHAINS[m["chain"]]["rpcs"]): m["selector"] for m in selected}
                for f in as_completed(futs):
                    pos_results[futs[f]] = f.result()
        stage["positions_fetch"] = round(time.time() - t_pos, 2)
        for m in selected:
            pos, pages, trunc, err = pos_results.get(m["selector"], ([], 0, False, "no result"))
            if err:
                self.errors.append(f"positions {m['selector']}: {err[:200]}")
            positions_scanned += len(pos)
            if trunc:
                truncated.append(m["selector"])
            market_rows.append({
                "chain": m["chain"], "chain_id": m["chain_id"], "market_id": m["market_id"],
                "loan_symbol": m["loan_symbol"], "collateral_symbol": m["coll_symbol"],
                "lltv": m["lltv"], "lif": round(m["lif"], 6),
                "supply_usd": round(m["supply_usd"], 2), "borrow_usd": round(m["borrow_usd"], 2),
                "loan_price_usd": m["loan_price_usd"], "collateral_price_usd": m["coll_price_usd"],
                "positions_scanned": len(pos), "positions_pages": pages, "positions_truncated": trunc,
            })
            cid = m["chain_id"]
            loan_scale = 10 ** m["loan_decimals"]
            coll_scale = 10 ** m["coll_decimals"]
            loan_px, coll_px, lltv_wad, lif = m["loan_price_usd"], m["coll_price_usd"], m["lltv_wad"], m["lif"]
            gas = self.gas_info.get(m["chain"])
            gas_usd = gas["gas_cost_usd"] if gas else None
            for row in pos:
                try:
                    coll_raw = int(row["collateral_assets"])
                    borrow_raw = int(row["borrow_assets"])
                except Exception:
                    continue
                if borrow_raw <= 0:
                    continue
                borrow_usd = borrow_raw / loan_scale * loan_px
                if borrow_usd < args.min_borrow_usd:
                    continue
                coll_usd = coll_raw / coll_scale * coll_px
                max_borrow_usd = coll_usd * (lltv_wad / WAD)
                hf = max_borrow_usd / borrow_usd
                if hf >= args.hf_threshold:
                    continue
                liquidatable = hf < 1.0
                if liquidatable:
                    repay_usd = min(borrow_usd, coll_usd / lif)
                    gross = repay_usd * (lif - 1.0)
                    net = gross - gas_usd if gas_usd is not None else None
                else:
                    repay_usd, gross, net = 0.0, 0.0, 0.0 if gas_usd is not None else None
                candidates.append({
                    "chain": m["chain"], "chain_id": cid, "market_id": m["market_id"], "market_selector": m["selector"],
                    "borrower": row["borrower_address"].lower(),
                    "loan_symbol": m["loan_symbol"], "collateral_symbol": m["coll_symbol"],
                    "lltv": m["lltv"], "lif": round(lif, 6),
                    "collateral_raw": str(coll_raw), "borrow_raw": str(borrow_raw),
                    "borrow_shares": str(row.get("borrow_shares", "")),
                    "collateral_usd": round(coll_usd, 4),
                    "borrow_usd": round(borrow_usd, 4),
                    "max_borrow_usd": round(max_borrow_usd, 4),
                    "hf": round(hf, 6),
                    "liquidatable": liquidatable,
                    "collateral_drop_to_liq_pct": round(max(0.0, (1.0 - hf)) * 100.0, 4),
                    "est_repay_usd": round(repay_usd, 4),
                    "est_gross_profit_usd": round(gross, 4),
                    "est_gas_cost_usd": round(gas_usd, 4) if gas_usd is not None else None,
                    "est_net_profit_usd": round(net, 4) if net is not None else None,
                    "market_supply_usd": round(m["supply_usd"], 2),
                    "market_borrow_usd": round(m["borrow_usd"], 2),
                    "_m": m,  # internal, stripped before output
                })
        candidates.sort(key=lambda c: (c["hf"], -c["est_gross_profit_usd"]))

        # 5) verify top candidates on-chain
        verifications = []
        if args.verify_top > 0:
            for cand in candidates[: args.verify_top]:
                v = self._verify(cand)
                verifications.append(v)
                cand["verified"] = v["verified"]
                if args.verbose:
                    print(f"[liq] verify {cand['chain']} {cand['borrower'][:10]}… hf={cand['hf']} -> verified={v['verified']} "
                          f"hf_oracle={v.get('hf_oracle_full_recompute')}", file=sys.stderr)

        liq = [c for c in candidates if c["liquidatable"]]
        near = [c for c in candidates if not c["liquidatable"]]
        summary = {
            "chains": chains,
            "markets_listed_fetched": n_listed,
            "markets_priced": priced,
            "markets_above_min_size": len(above),
            "markets_scanned": len(selected),
            "min_size_usd": args.min_size,
            "hf_threshold": args.hf_threshold,
            "max_markets": args.max_markets,
            "max_pages_per_market": args.max_pages,
            "positions_scanned": positions_scanned,
            "markets_truncated": truncated,
            "candidates": len(candidates),
            "liquidatable_now": len(liq),
            "near_liquidation": len(near),
            "best_hf": candidates[0]["hf"] if candidates else None,
            "gross_profit_usd_liquidatable": round(sum(c["est_gross_profit_usd"] for c in liq), 2),
            "net_profit_usd_liquidatable": round(sum(c["est_net_profit_usd"] or 0.0 for c in liq), 2),
            "gas": {k: v for k, v in self.gas_info.items() if v},
            "verifications_run": len(verifications),
            "verifications_passed": sum(1 for v in verifications if v["verified"]),
            "errors": self.errors[:40],
            "error_count": len(self.errors),
            "stage_timings_s": stage,
            "elapsed_s": round(time.time() - started, 2),
        }
        for m in selected:
            pass
        for c in candidates:
            c.pop("_m", None)
        result = {
            "tool": "liq_scan.py",
            "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(),
            "params": {
                "chains": chains, "min_size": args.min_size, "hf": args.hf_threshold,
                "max_markets": args.max_markets, "max_pages": args.max_pages, "min_borrow_usd": args.min_borrow_usd,
                "include_unlisted": args.include_unlisted, "verify_top": args.verify_top, "gas_units": args.gas_units,
                "pos_workers": args.pos_workers,
            },
            "data_sources": {
                "markets": f"{API_BASE}/v0/blue/markets",
                "state": f"{API_BASE}/v0/blue/markets/{{chain_id}}:{{market_id}}/state",
                "borrow_positions": f"{API_BASE}/v0/blue/markets/{{chain_id}}:{{market_id}}/borrow-positions",
                "token_price": f"{API_BASE}/v0/tokens/{{chain_id}}:{{address}}/price",
                "morpho_blue": MORPHO_BLUE,
            },
            "summary": summary,
            "markets": market_rows,
            "candidates": candidates,
            "verifications": verifications,
            "notes": [
                "Read-only: public Morpho Read API + JSON-RPC eth_call; nothing is signed or broadcast.",
                "Morpho Blue address: 0xBBBBBbbBBb9cC5e90e3b3Af64bdAF62C37EEFFCb on Ethereum/Base, 0x6c247b1F6182318877311737BaC0844bAa518F5e on Arbitrum.",
                "Public Read API quota: 5,000 requests/hour per IP; a full 3-chain run uses ~1,100 requests (states for all listed markets + token meta/price per token).",
                "HF = collateral_usd * lltv / borrow_usd using API token USD prices; borrow_assets is the API's accrued debt (rounded up).",
                "HF < 1.0 => liquidatable now. Positions are ordered by borrow shares desc by the API; max_pages*1000 largest borrowers per market are scanned.",
                "LIF = min(1.15, 1/(1 - 0.3*(1-lltv))). est_gross_profit_usd = repay_usd*(LIF-1) with repay_usd = min(borrow_usd, collateral_usd/LIF); assumes full close, oracle prices, zero slippage; Morpho Blue has no 50% close factor.",
                "est_net_profit_usd = gross - gas (gas_units * eth_gasPrice * native USD); ignores swap slippage, flashloan fees, priority fees and L1 data fees (Base).",
                "collateral_drop_to_liq_pct = (1 - HF)*100: approx % collateral price drop that makes a non-liquidatable position liquidatable.",
            ],
        }
        return result

    # ---- positions
    def _fetch_positions(self, m: dict, rpcs: list[str]) -> tuple[list[dict], int, bool, str | None]:
        rows: list[dict] = []
        cursor, pages = None, 0
        limit = self.args.positions_limit
        trunc = False
        while True:
            params = {"limit": limit}
            if cursor:
                params["cursor"] = cursor
            try:
                d = api_get(f"/v0/blue/markets/{m['selector']}/borrow-positions", params)
            except ApiError as e:
                return rows, pages, trunc, str(e)
            rows.extend(d.get("data") or [])
            pages += 1
            cursor = d.get("cursor")
            if not cursor:
                break
            if pages >= self.args.max_pages:
                trunc = True
                break
        return rows, pages, trunc, None

    # ---- gas
    def _gas_info(self, chain: str) -> dict | None:
        cfg = CHAINS[chain]
        cid = cfg["chain_id"]
        try:
            gp_hex = rpc_call(cfg["rpcs"], "eth_gasPrice", [])
            gas_price_wei = int(gp_hex, 16)
        except Exception as e:
            with self.lock:
                self.errors.append(f"gasPrice {chain}: {str(e)[:120]}")
            return None
        native_px = self.price.get((cid, cfg["wrapped_native"].lower()))
        if native_px is None:
            native_px = self.fetch_price(cid, cfg["wrapped_native"])
            self.price[(cid, cfg["wrapped_native"].lower())] = native_px
        cost = (self.args.gas_units * gas_price_wei / 1e18 * native_px) if native_px is not None else None
        return {
            "chain": chain, "gas_units": self.args.gas_units, "gas_price_wei": gas_price_wei,
            "gas_price_gwei": round(gas_price_wei / 1e9, 4), "native_price_usd": native_px,
            "gas_cost_usd": round(cost, 4) if cost is not None else None,
        }

    # ---- on-chain verification
    def _verify(self, cand: dict) -> dict:
        m = cand["_m"]
        chain = cand["chain"]
        cfg = CHAINS[chain]
        rpcs = cfg["rpcs"]
        out: dict = {
            "chain": chain, "chain_id": cand["chain_id"], "market_id": cand["market_id"],
            "borrower": cand["borrower"], "hf_api": cand["hf"], "verified": False, "checks": {}, "errors": [],
        }
        try:
            chain_id_hex = rpc_call(rpcs, "eth_chainId", [])
            block_hex = rpc_call(rpcs, "eth_blockNumber", [])
            out["block"] = int(block_hex, 16)
            out["checks"]["chain_id_ok"] = int(chain_id_hex, 16) == cfg["chain_id"]
        except Exception as e:
            out["errors"].append(f"rpc: {str(e)[:140]}")
            return out

        mid = cand["market_id"]
        morpho = MORPHO_BLUE[chain]
        out["morpho_blue"] = morpho
        # 1) idToMarketParams
        try:
            raw = eth_call(rpcs, morpho, SEL_ID_TO_MARKET_PARAMS + mid[2:])
            w = words_of(raw)
            loan, coll, oracle, irm, lltv_wad = (addr_word(w[0]), addr_word(w[1]), addr_word(w[2]),
                                                 addr_word(w[3]), w[4])
            enc = b"".join(int(x, 16).to_bytes(32, "big") for x in (loan, coll, oracle, irm)) + lltv_wad.to_bytes(32, "big")
            recomputed_id = "0x" + keccak(enc).hex()
            out.update({"onchain_loan_token": loan, "onchain_collateral_token": coll, "onchain_oracle": oracle,
                        "onchain_irm": irm, "onchain_lltv_wad": str(lltv_wad), "recomputed_id": recomputed_id})
            out["checks"]["params_hash_matches_id"] = recomputed_id.lower() == mid.lower()
            out["checks"]["params_match_api_config"] = (
                loan == m["loan_token"].lower() and coll == m["collateral_token"].lower()
                and oracle == m["oracle_address"].lower() and irm == m["irm_address"].lower()
                and lltv_wad == int(m["lltv_wad"])
            )
        except Exception as e:
            out["errors"].append(f"idToMarketParams: {str(e)[:140]}")
            return out

        # 2) position(id, borrower)
        try:
            data = SEL_POSITION + mid[2:] + cand["borrower"][2:].rjust(64, "0")
            w = words_of(eth_call(rpcs, morpho, data))
            on_supply_shares, on_borrow_shares, on_coll = w[0], w[1], w[2]
            out.update({"onchain_supply_shares": str(on_supply_shares), "onchain_borrow_shares": str(on_borrow_shares),
                        "onchain_collateral": str(on_coll)})
            out["checks"]["collateral_matches_api"] = str(on_coll) == cand["collateral_raw"]
            out["checks"]["borrow_shares_matches_api"] = str(on_borrow_shares) == cand["borrow_shares"]
        except Exception as e:
            out["errors"].append(f"position: {str(e)[:140]}")
            return out

        # 3) market(id) totals
        try:
            w = words_of(eth_call(rpcs, morpho, SEL_MARKET + mid[2:]))
            tsa, tss, tba, tbs, last_update, fee = w[:6]
            out.update({"onchain_market": {
                "total_supply_assets": str(tsa), "total_supply_shares": str(tss),
                "total_borrow_assets": str(tba), "total_borrow_shares": str(tbs),
                "last_update": last_update, "fee": str(fee),
            }})
            # borrow assets from on-chain shares/totals (Morpho toAssetsUp, virtual assets/shares)
            on_borrow_assets = expected_borrow_assets(on_borrow_shares, tba, tbs)
            out["onchain_borrow_assets_unaccrued"] = str(on_borrow_assets)
            out["api_borrow_assets_accrued"] = cand["borrow_raw"]
        except Exception as e:
            out["errors"].append(f"market: {str(e)[:140]}")
            return out

        # 4) oracle.price()
        price = None
        try:
            w = words_of(eth_call(rpcs, oracle, SEL_ORACLE_PRICE))
            price = w[0]
            out["oracle_price_raw"] = str(price)
        except Exception as e:
            out["errors"].append(f"oracle.price(): {str(e)[:140]}")

        out["checks"]["oracle_price_ok"] = bool(price and price > 0)
        if price:
            coll_raw = int(cand["collateral_raw"])
            lltv_wad = int(m["lltv_wad"])
            # HF at oracle price, two debt measures: API accrued borrow and on-chain (unaccrued) totals
            hf_oracle_api_debt = (coll_raw * price / ORACLE_PRICE_SCALE) * (lltv_wad / WAD) / int(cand["borrow_raw"])
            out["hf_oracle_api_debt"] = round(hf_oracle_api_debt, 6)
            on_borrow_assets = int(out["onchain_borrow_assets_unaccrued"])
            if on_borrow_assets > 0:
                hf_oracle_onchain = (coll_raw * price / ORACLE_PRICE_SCALE) * (lltv_wad / WAD) / on_borrow_assets
                out["hf_oracle_full_recompute"] = round(hf_oracle_onchain, 6)
            out["hf_oracle_delta_vs_api"] = round((hf_oracle_api_debt - cand["hf"]) / cand["hf"] * 100.0, 3) if cand["hf"] else None

        checks = out["checks"]
        out["verified"] = all(bool(checks.get(k)) for k in (
            "chain_id_ok", "params_hash_matches_id", "params_match_api_config",
            "collateral_matches_api", "borrow_shares_matches_api", "oracle_price_ok"))
        return out


# --------------------------------------------------------------------------- reporting
def fmt_usd(v: float | None) -> str:
    if v is None:
        return "-"
    a = abs(v)
    if a >= 1e9:
        return f"${v/1e9:.2f}B"
    if a >= 1e6:
        return f"${v/1e6:.2f}M"
    if a >= 1e3:
        return f"${v/1e3:.1f}k"
    return f"${v:.2f}"


def print_report(res: dict, limit: int) -> None:
    s = res["summary"]
    p = res["params"]
    print("\n=== Morpho Blue liquidation scan (read-only) ===")
    print(f"generated_at={res['generated_at']}  chains={','.join(p['chains'])}  min_size={fmt_usd(p['min_size'])}  hf<{p['hf']}  max_markets={p['max_markets']}  max_pages={p['max_pages']}  gas_units={p['gas_units']}")
    print(f"markets: listed={s['markets_listed_fetched']} priced={s['markets_priced']} above_min_size={s['markets_above_min_size']} scanned={s['markets_scanned']}  positions_scanned={s['positions_scanned']}  truncated_markets={len(s['markets_truncated'])}")
    print(f"candidates(HF<{p['hf']}): {s['candidates']}  liquidatable_now(HF<1): {s['liquidatable_now']}  near_liq: {s['near_liquidation']}  best_hf={s['best_hf']}  verifications {s['verifications_passed']}/{s['verifications_run']} passed  elapsed={s['elapsed_s']}s")
    if s["errors"]:
        print(f"errors: {s['error_count']} (first: {s['errors'][0][:120]})")
    if s["gas"]:
        print("gas: " + "  ".join(f"{c}: {g['gas_price_gwei']} gwei x {g['gas_units']:,} = {fmt_usd(g['gas_cost_usd'])}" for c, g in s["gas"].items()))

    ms = res["markets"]
    if ms:
        print(f"\nScanned markets ({len(ms)}):")
        print(f"{'chain':<9} {'collateral/loan':<22} {'lltv':>5} {'supply':>9} {'borrow':>9} {'positions':>9} {'trunc':>5}  market_id")
        for m in ms:
            pair = f"{m['collateral_symbol']}/{m['loan_symbol']}"[:22]
            print(f"{m['chain']:<9} {pair:<22} {m['lltv']:>5.2f} {fmt_usd(m['supply_usd']):>9} {fmt_usd(m['borrow_usd']):>9} {m['positions_scanned']:>9} {str(m['positions_truncated']):>5}  {m['market_id'][:18]}…")

    cs = res["candidates"]
    if cs:
        show = cs[:limit]
        print(f"\nCandidates HF<{p['hf']} sorted by HF (showing {len(show)} of {len(cs)}; * = liquidatable now):")
        hdr = f"{'':1}{'HF':>7} {'chain':<9} {'borrower':<14} {'market':<20} {'borrow_usd':>10} {'coll_usd':>10} {'LIF':>6} {'repay_usd':>10} {'gross_profit':>12} {'net_profit':>10} {'drop%':>7}"
        print(hdr)
        print("-" * len(hdr))
        for c in show:
            star = "*" if c["liquidatable"] else " "
            mk = f"{c['collateral_symbol']}/{c['loan_symbol']} {c['lltv']:.2f}"[:20]
            print(f"{star}{c['hf']:>7.4f} {c['chain']:<9} {c['borrower'][:6]}..{c['borrower'][-5:]:<7} {mk:<20} "
                  f"{fmt_usd(c['borrow_usd']):>10} {fmt_usd(c['collateral_usd']):>10} {c['lif']:>6.4f} "
                  f"{fmt_usd(c['est_repay_usd']):>10} {fmt_usd(c['est_gross_profit_usd']):>12} {fmt_usd(c['est_net_profit_usd']):>10} {c['collateral_drop_to_liq_pct']:>7.2f}")
    else:
        print(f"\nNo positions with HF < {p['hf']} in the scanned markets.")

    for v in res["verifications"]:
        c = v["checks"]
        print(f"\nVerification {v['chain']} {v['borrower']} market {v['market_id'][:14]}… @ block {v.get('block')}: verified={v['verified']}")
        print(f"  checks: " + ", ".join(f"{k}={val}" for k, val in c.items()))
        if "hf_oracle_api_debt" in v:
            print(f"  hf_api={v['hf_api']}  hf_oracle(api debt)={v['hf_oracle_api_debt']}  hf_oracle(on-chain shares/totals)={v.get('hf_oracle_full_recompute')}  delta={v.get('hf_oracle_delta_vs_api')}%")
        if v["errors"]:
            print(f"  errors: {v['errors']}")


def main() -> int:
    ap = argparse.ArgumentParser(description="Morpho Blue liquidation-risk scanner (read-only; public Read API + eth_call)")
    ap.add_argument("--chains", default="ethereum,base,arbitrum", help="comma list: ethereum,base,arbitrum")
    ap.add_argument("--min-size", type=float, default=100_000.0, help="minimum market supply in USD (default 100000)")
    ap.add_argument("--hf", type=float, default=1.05, help="health-factor threshold for candidates; HF<1 = liquidatable (default 1.05)")
    ap.add_argument("--max-markets", type=int, default=20, help="scan borrow positions for at most N markets with largest supply (default 20)")
    ap.add_argument("--max-pages", type=int, default=5, help="max borrow-positions pages (x1000 rows) per market (default 5)")
    ap.add_argument("--positions-limit", type=int, default=1000, help="page size for borrow-positions (default/max 1000)")
    ap.add_argument("--min-borrow-usd", type=float, default=1.0, help="ignore dust positions with borrow below this USD (default 1.0; 0 = list every HF candidate)")
    ap.add_argument("--include-unlisted", action="store_true", help="include markets absent from Morpho's public registry (listed=false filter off)")
    ap.add_argument("--verify-top", type=int, default=2, help="verify top K candidates via eth_call (default 2; 0 disables)")
    ap.add_argument("--gas-units", type=int, default=DEFAULT_GAS_UNITS, help="assumed gas units per liquidation (default 450000)")
    ap.add_argument("--workers", type=int, default=8, help="HTTP concurrency for API reads (default 8)")
    ap.add_argument("--pos-workers", type=int, default=4, help="markets whose borrow-positions are fetched in parallel (default 4)")
    ap.add_argument("--print-limit", type=int, default=30, help="max candidate rows printed (default 30)")
    ap.add_argument("--out-dir", default=str(Path(__file__).resolve().parent / "out"), help="output directory")
    ap.add_argument("--out", default=None, help="explicit output JSON path")
    ap.add_argument("--verbose", action="store_true", help="progress lines on stderr")
    args = ap.parse_args()

    names = [c.strip().lower() for c in args.chains.split(",") if c.strip()]
    unknown = [c for c in names if c not in CHAINS]
    if unknown:
        print(f"unknown chains: {unknown}; supported: {list(CHAINS)}", file=sys.stderr)
        return 2
    args.chain_names = names
    args.hf_threshold = args.hf

    ts = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%d_%H%M%S")
    try:
        res = Scanner(args).run()
    except KeyboardInterrupt:
        return 130

    out_path = Path(args.out) if args.out else Path(args.out_dir) / f"liq_{ts}.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(res, indent=1), encoding="utf-8")
    print_report(res, args.print_limit)
    print(f"\nwrote {out_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
