"""Blind incremental daily + resumable historical backfill collector for EVM ERC-20 Transfer activity.

Uses Alchemy's `alchemy_getAssetTransfers` (no 10-block eth_getLogs free-tier cap!)
with automatic pagination across any block range. Reads token/chain config from R2
(config/global_stablecoins.json + config/stablecoins.json) — zero hardcoded token
names, addresses, or keys live in this repository.

Usage:
    python -m src.collect_global_activity --mode daily
    python -m src.collect_global_activity --mode backfill --months 12 --chains base,polygon,arbitrum,avalanche,optimism,celo,gnosis,bnb
"""

from __future__ import annotations

import argparse
import calendar
import json
import logging
import os
import time
import urllib.request
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from .r2 import get_bucket, load_env, make_s3

log = logging.getLogger("ledger-sync.global-activity")

ZERO_ADDR = "0x0000000000000000000000000000000000000000"

CONFIG_KEY = "config/global_stablecoins.json"
AFRICA_CONFIG_KEY = "config/stablecoins.json"
OUT_KEY = "public/global-stablecoins/activity_history.json"
CURSOR_KEY = "private/state/global_activity_cursor.json"
RAW_ROWS_KEY = "private/state/global_activity_rows.json"
BACKFILL_KEY = "private/state/global_activity_backfill.json"

ALCHEMY_SUBDOMAIN = {
    "ethereum": "eth-mainnet",
    "eth": "eth-mainnet",
    "base": "base-mainnet",
    "polygon": "polygon-mainnet",
    "arbitrum": "arb-mainnet",
    "optimism": "opt-mainnet",
    "avalanche": "avax-mainnet",
    "avalanche_c": "avax-mainnet",
    "bnb": "bnb-mainnet",
    "bsc": "bnb-mainnet",
    "celo": "celo-mainnet",
    "gnosis": "gnosis-mainnet",
    "linea": "linea-mainnet",
    "worldchain": "worldchain-mainnet",
}

HEADERS = {"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"}


def _norm_chain(ch: str) -> str:
    c = ch.lower().strip()
    if c == "avalanche_c":
        return "avalanche"
    if c == "bsc":
        return "bnb"
    if c == "eth":
        return "ethereum"
    return c


def _rpc_url(chain: str, api_key: str) -> str | None:
    sub = ALCHEMY_SUBDOMAIN.get(_norm_chain(chain))
    if not sub:
        return None
    return f"https://{sub}.g.alchemy.com/v2/{api_key}"


def _rpc(url: str, method: str, params: list, retries: int = 6):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode("utf-8")
    last_err = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, data=body, headers=HEADERS)
            with urllib.request.urlopen(req, timeout=30) as r:
                resp = json.loads(r.read().decode("utf-8"))
            if "error" in resp:
                err_msg = str(resp["error"])
                if any(k in err_msg.lower() for k in ("429", "too many", "rate limit", "compute units")):
                    time.sleep(min(32, 2 ** (attempt + 1)))
                raise RuntimeError(err_msg)
            return resp.get("result")
        except Exception as e:
            last_err = e
            msg = str(e).lower()
            if "429" in msg or "too many" in msg or "rate limit" in msg:
                time.sleep(min(32, 2 ** (attempt + 1)))
            else:
                time.sleep(0.5 * (attempt + 1))
    raise last_err if last_err else RuntimeError("RPC failed")


def _get_latest_block(url: str) -> int:
    return int(_rpc(url, "eth_blockNumber", []), 16)


def _get_block_ts(url: str, block_num: int) -> int:
    b = _rpc(url, "eth_getBlockByNumber", [hex(block_num), False])
    return int(b["timestamp"], 16) if b and b.get("timestamp") else 0


def _find_block_at_ts(url: str, target_ts: int, latest: int) -> int:
    lo, hi = 1, latest
    latest_ts = _get_block_ts(url, latest)
    if target_ts >= latest_ts:
        return latest
    while lo < hi:
        mid = (lo + hi) // 2
        ts = _get_block_ts(url, mid)
        if ts < target_ts:
            lo = mid + 1
        else:
            hi = mid
        if hi - lo <= 16:
            break
    return lo


def _fetch_contract_transfers(
    url: str,
    address: str,
    start_block: int,
    end_block: int,
    max_pages: int = 60,
) -> list[dict]:
    """Fetch ERC-20 transfers via alchemy_getAssetTransfers (works on Free Tier!)."""
    if start_block > end_block:
        return []
    out: list[dict] = []
    page_key: str | None = None
    for _ in range(max_pages):
        params: dict = {
            "fromBlock": hex(start_block),
            "toBlock": hex(end_block),
            "contractAddresses": [address],
            "category": ["erc20"],
            "withMetadata": False,
            "excludeZeroValue": True,
            "maxCount": "0x3e8",  # 1000 per page
        }
        if page_key:
            params["pageKey"] = page_key
        res = _rpc(url, "alchemy_getAssetTransfers", [params], retries=3)
        if not res:
            break
        batch = res.get("transfers") or []
        out.extend(batch)
        page_key = res.get("pageKey")
        if not page_key or not batch:
            break
        time.sleep(0.15)
    return out


def _decode_asset_transfer_stats(transfers_list: list[dict], fallback_decimals: int = 18) -> dict:
    transfers = 0
    senders: set[str] = set()
    receivers: set[str] = set()
    t_loc = 0.0
    m_loc = 0.0
    b_loc = 0.0

    for tx in transfers_list:
        frm = (tx.get("from") or "").lower()
        to = (tx.get("to") or "").lower()
        val = 0.0
        raw_v = tx.get("value")
        if raw_v is not None:
            try:
                val = float(raw_v)
            except Exception:
                val = 0.0
        if val == 0.0:
            rc = tx.get("rawContract") or {}
            hex_v = rc.get("value")
            if hex_v:
                try:
                    dec = int(rc.get("decimal"), 16) if isinstance(rc.get("decimal"), str) and rc.get("decimal", "").startswith("0x") else int(rc.get("decimal") or fallback_decimals)
                    val = int(hex_v, 16) / (10 ** dec)
                except Exception:
                    val = 0.0
        transfers += 1
        if frm and frm != ZERO_ADDR:
            senders.add(frm)
        if to and to != ZERO_ADDR:
            receivers.add(to)
        if frm == ZERO_ADDR:
            m_loc += val
        elif to == ZERO_ADDR:
            b_loc += val
        else:
            t_loc += val

    return {
        "transfers": transfers,
        "active_senders": len(senders),
        "active_receivers": len(receivers),
        "transfer_vol_local": t_loc,
        "mint_vol_local": m_loc,
        "burn_vol_local": b_loc,
    }


def _load_fx() -> dict[str, float]:
    try:
        req = urllib.request.Request("https://open.er-api.com/v6/latest/USD", headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=15) as r:
            rates = json.loads(r.read().decode("utf-8")).get("rates", {})
        return {k.upper(): float(v) for k, v in rates.items() if v}
    except Exception as e:
        log.warning("FX fetch failed: %s", e)
        return {}


def _to_usd(amount: float, currency: str, fx: dict[str, float]) -> float:
    rate = fx.get(currency.upper(), 0.0)
    return amount / rate if rate > 0 else 0.0


def _r2_get_json(s3, bucket: str, key: str, default):
    try:
        obj = s3.get_object(Bucket=bucket, Key=key)
        return json.loads(obj["Body"].read().decode("utf-8"))
    except Exception:
        return default


def _r2_put_json(s3, bucket: str, key: str, data) -> None:
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(data, indent=2).encode("utf-8"),
        ContentType="application/json; charset=utf-8",
    )


def _rebuild_and_publish(s3, bucket: str, rows_map: dict[str, dict]) -> dict:
    rows = list(rows_map.values())
    by_month_map = defaultdict(lambda: {
        "transfers": 0, "active_senders": 0, "active_receivers": 0,
        "transfer_vol_usd": 0.0, "mint_vol_usd": 0.0, "burn_vol_usd": 0.0, "net_mint_usd": 0.0,
        "by_token": {}, "by_chain": {},
    })
    by_token_map = defaultdict(lambda: {
        "token": "", "currency": "", "chains": set(),
        "total_transfers": 0, "total_transfer_vol_usd": 0.0,
        "total_mint_vol_usd": 0.0, "total_burn_vol_usd": 0.0, "total_net_mint_usd": 0.0,
        "by_chain": defaultdict(lambda: {"transfers": 0, "transfer_vol_usd": 0.0, "latest_senders": 0, "latest_receivers": 0}),
        "monthly": defaultdict(lambda: {"transfers": 0, "active_senders": 0, "active_receivers": 0, "transfer_vol_usd": 0.0, "mint_vol_usd": 0.0, "burn_vol_usd": 0.0, "net_mint_usd": 0.0}),
    })

    for r in rows:
        m = by_month_map[r["month"]]
        m["transfers"] += int(r["transfers"])
        m["active_senders"] += int(r["active_senders"])
        m["active_receivers"] += int(r["active_receivers"])
        m["transfer_vol_usd"] += float(r["transfer_vol_usd"])
        m["mint_vol_usd"] += float(r.get("mint_vol_usd", 0))
        m["burn_vol_usd"] += float(r.get("burn_vol_usd", 0))
        m["net_mint_usd"] += float(r.get("net_mint_usd", 0))
        m["by_token"][r["token"]] = round(m["by_token"].get(r["token"], 0.0) + float(r["transfer_vol_usd"]), 2)
        m["by_chain"][r["chain"]] = round(m["by_chain"].get(r["chain"], 0.0) + float(r["transfer_vol_usd"]), 2)

        t = by_token_map[r["token"]]
        t["token"] = r["token"]
        t["currency"] = r["currency"]
        t["chains"].add(r["chain"])
        t["total_transfers"] += int(r["transfers"])
        t["total_transfer_vol_usd"] += float(r["transfer_vol_usd"])
        t["total_mint_vol_usd"] += float(r.get("mint_vol_usd", 0))
        t["total_burn_vol_usd"] += float(r.get("burn_vol_usd", 0))
        t["total_net_mint_usd"] += float(r.get("net_mint_usd", 0))
        bc = t["by_chain"][r["chain"]]
        bc["transfers"] += int(r["transfers"])
        bc["transfer_vol_usd"] = round(bc["transfer_vol_usd"] + float(r["transfer_vol_usd"]), 2)
        tm = t["monthly"][r["month"]]
        tm["transfers"] += int(r["transfers"])
        tm["active_senders"] += int(r["active_senders"])
        tm["active_receivers"] += int(r["active_receivers"])
        tm["transfer_vol_usd"] += float(r["transfer_vol_usd"])
        tm["mint_vol_usd"] += float(r.get("mint_vol_usd", 0))
        tm["burn_vol_usd"] += float(r.get("burn_vol_usd", 0))
        tm["net_mint_usd"] += float(r.get("net_mint_usd", 0))

    by_month = []
    for mk in sorted(by_month_map):
        d = by_month_map[mk]
        by_month.append({
            "month": mk,
            "transfers": d["transfers"],
            "active_senders": d["active_senders"],
            "active_receivers": d["active_receivers"],
            "transfer_vol_usd": round(d["transfer_vol_usd"], 2),
            "mint_vol_usd": round(d["mint_vol_usd"], 2),
            "burn_vol_usd": round(d["burn_vol_usd"], 2),
            "net_mint_usd": round(d["net_mint_usd"], 2),
            "by_token": d["by_token"],
            "by_chain": d["by_chain"],
        })

    by_token = []
    for _, d in sorted(by_token_map.items(), key=lambda x: -x[1]["total_transfer_vol_usd"]):
        m_keys = sorted(d["monthly"].keys())
        lm = m_keys[-1]
        lrow = d["monthly"][lm]
        by_token.append({
            "token": d["token"],
            "currency": d["currency"],
            "chains": sorted(d["chains"]),
            "total_transfers": d["total_transfers"],
            "total_transfer_vol_usd": round(d["total_transfer_vol_usd"], 2),
            "total_mint_vol_usd": round(d["total_mint_vol_usd"], 2),
            "total_burn_vol_usd": round(d["total_burn_vol_usd"], 2),
            "total_net_mint_usd": round(d["total_net_mint_usd"], 2),
            "latest_month": lm,
            "latest_transfers": lrow["transfers"],
            "latest_senders": lrow["active_senders"],
            "latest_receivers": lrow["active_receivers"],
            "latest_transfer_vol_usd": round(lrow["transfer_vol_usd"], 2),
            "latest_net_mint_usd": round(lrow["net_mint_usd"], 2),
            "by_chain": dict(d["by_chain"]),
            "monthly": [
                {"month": k, **{kk: round(vv, 2) if isinstance(vv, float) else vv for kk, vv in d["monthly"][k].items()}}
                for k in m_keys
            ],
        })

    payload = {
        "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "chains_covered": sorted({r["chain"] for r in rows}),
        "tokens_count": len(by_token),
        "months_count": len(by_month),
        "totals": {
            "total_transfers": sum(x["transfers"] for x in by_month),
            "total_transfer_vol_usd": round(sum(x["transfer_vol_usd"] for x in by_month), 2),
            "total_mint_vol_usd": round(sum(x["mint_vol_usd"] for x in by_month), 2),
            "total_burn_vol_usd": round(sum(x["burn_vol_usd"] for x in by_month), 2),
            "total_net_mint_usd": round(sum(x["net_mint_usd"] for x in by_month), 2),
        },
        "by_month": by_month,
        "by_token": by_token,
        "raw_rows_count": len(rows),
    }

    _r2_put_json(s3, bucket, RAW_ROWS_KEY, rows_map)
    _r2_put_json(s3, bucket, OUT_KEY, payload)
    return payload


def _month_bounds(ym: str) -> tuple[int, int]:
    y, m = int(ym[:4]), int(ym[5:7])
    last_day = calendar.monthrange(y, m)[1]
    t0 = int(datetime(y, m, 1, 0, 0, 0, tzinfo=timezone.utc).timestamp())
    t1 = int(datetime(y, m, last_day, 23, 59, 59, tzinfo=timezone.utc).timestamp())
    return t0, t1


def _recent_months(n: int) -> list[str]:
    now = datetime.now(timezone.utc)
    y, m = now.year, now.month
    out = []
    for _ in range(n):
        m -= 1
        if m == 0:
            m = 12
            y -= 1
        out.append(f"{y:04d}-{m:02d}")
    return out


def _load_all_evm_configs(s3, bucket: str) -> list[dict]:
    """Merge global + Africa EVM deployments (deduplicated by chain+address)."""
    g = _r2_get_json(s3, bucket, CONFIG_KEY, [])
    af = _r2_get_json(s3, bucket, AFRICA_CONFIG_KEY, [])
    if isinstance(af, dict):
        af_items = af.get("tokens") or af.get("deployments") or []
    else:
        af_items = af if isinstance(af, list) else []

    seen: set[tuple[str, str]] = set()
    out: list[dict] = []
    for item in (g + af_items):
        if not isinstance(item, dict):
            continue
        ch = _norm_chain(item.get("chain", ""))
        addr = (item.get("address") or "").lower()
        if not addr.startswith("0x") or ch not in ALCHEMY_SUBDOMAIN:
            continue
        if (ch, addr) in seen:
            continue
        seen.add((ch, addr))
        out.append({
            "token_name": item.get("token_name") or item.get("symbol") or "",
            "currency": (item.get("currency") or item.get("fiat_symbol") or "").upper(),
            "chain": ch,
            "address": addr,
        })
    return out


def run(mode: str, months: int, chains_filter: list[str] | None, max_tokens_per_chain: int = 0, max_chunks: int = 0, only_new: bool = False, ignore_checkpoints: bool = False) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-7s | %(message)s", datefmt="%H:%M:%S")
    env_path = Path(r"c:\Users\User\Desktop\Africa Chain Index\pipeline\.env")
    if env_path.exists():
        for k, v in load_env(env_path).items():
            os.environ.setdefault(k, v)
    api_key = os.environ.get("ALCHEMY_API_KEY", "").strip()
    if not api_key:
        raise RuntimeError("ALCHEMY_API_KEY missing")

    env = dict(os.environ)
    bucket = get_bucket(env)
    s3 = make_s3(env)

    cfg = _load_all_evm_configs(s3, bucket)
    if not cfg:
        raise RuntimeError("No EVM contracts loaded from R2")

    by_chain_cfg: dict[str, list[dict]] = defaultdict(list)
    for item in cfg:
        by_chain_cfg[item["chain"]].append(item)

    if chains_filter:
        allow = {_norm_chain(c) for c in chains_filter}
        by_chain_cfg = {k: v for k, v in by_chain_cfg.items() if k in allow}

    fx = _load_fx()
    rows_map: dict[str, dict] = _r2_get_json(s3, bucket, RAW_ROWS_KEY, {})
    cursor: dict[str, int] = _r2_get_json(s3, bucket, CURSOR_KEY, {})
    done_bf: dict[str, bool] = _r2_get_json(s3, bucket, BACKFILL_KEY, {})

    cur_month = datetime.now(timezone.utc).strftime("%Y-%m")

    if mode == "daily":
        for ch, items in sorted(by_chain_cfg.items()):
            url = _rpc_url(ch, api_key)
            if not url:
                continue
            try:
                latest = _get_latest_block(url)
            except Exception as e:
                log.warning("[%s] latest block failed: %s", ch, e)
                continue
            start_b = int(cursor.get(ch, max(1, latest - 45_000)))
            if start_b >= latest:
                log.info("[%s] already synced to %d", ch, latest)
                continue

            log.info("[%s] daily scan %d -> %d (%d contracts)", ch, start_b, latest, len(items))
            for item in items:
                addr = item["address"]
                tok = item["token_name"]
                cur = item["currency"]
                try:
                    txs = _fetch_contract_transfers(url, addr, start_b, latest, max_pages=25)
                except Exception as e:
                    log.warning("  [%s/%s] failed: %s", ch, tok, e)
                    continue
                if not txs:
                    continue
                st = _decode_asset_transfer_stats(txs, int(item.get("decimals") or 18))
                if st["transfers"] == 0:
                    continue
                rk = f"{cur_month}|{ch}|{tok}"
                prev = rows_map.get(rk, {
                    "month": cur_month, "chain": ch, "token": tok, "currency": cur,
                    "transfers": 0, "active_senders": 0, "active_receivers": 0,
                    "transfer_vol_usd": 0.0, "mint_vol_usd": 0.0, "burn_vol_usd": 0.0, "net_mint_usd": 0.0,
                })
                t_usd = _to_usd(st["transfer_vol_local"], cur, fx)
                m_usd = _to_usd(st["mint_vol_local"], cur, fx)
                b_usd = _to_usd(st["burn_vol_local"], cur, fx)
                prev["transfers"] = int(prev["transfers"]) + st["transfers"]
                prev["active_senders"] = max(int(prev["active_senders"]), st["active_senders"])
                prev["active_receivers"] = max(int(prev["active_receivers"]), st["active_receivers"])
                prev["transfer_vol_usd"] = round(float(prev["transfer_vol_usd"]) + t_usd, 2)
                prev["mint_vol_usd"] = round(float(prev["mint_vol_usd"]) + m_usd, 2)
                prev["burn_vol_usd"] = round(float(prev["burn_vol_usd"]) + b_usd, 2)
                prev["net_mint_usd"] = round(float(prev["mint_vol_usd"]) - float(prev["burn_vol_usd"]), 2)
                rows_map[rk] = prev

            cursor[ch] = latest + 1
            _r2_put_json(s3, bucket, CURSOR_KEY, cursor)
        payload = _rebuild_and_publish(s3, bucket, rows_map)
        log.info("DAILY DONE -> $%.2f total transfer vol across %d chains", payload["totals"]["total_transfer_vol_usd"], len(payload["chains_covered"]))
        return

    # === UNCAP MODE: re-fetch ONLY rows that hit the 40,000 page cap with max_pages=500 ===
    if mode == "uncap":
        cfg_lookup = {(c["chain"], c["token_name"]): c for c in cfg}
        capped = [
            r for r in rows_map.values()
            if int(r.get("transfers", 0)) == 40_000
            and (not chains_filter or r["chain"] in {_norm_chain(c) for c in chains_filter})
        ]
        capped.sort(key=lambda r: (r["chain"], r["token"], r["month"]), reverse=True)
        log.info("UNCAP: found %d rows capped at 40,000 (max_chunks=%s)", len(capped), max_chunks or "all")
        if max_chunks > 0:
            capped = capped[:max_chunks]

        latest_cache: dict[str, int] = {}
        done_n = 0
        for r in capped:
            ch, tok, ym, cur = r["chain"], r["token"], r["month"], r["currency"]
            meta = cfg_lookup.get((ch, tok))
            if not meta:
                log.warning("  [%s %s %s] missing config — skipped", ch, ym, tok)
                continue
            url = _rpc_url(ch, api_key)
            if not url:
                continue
            if ch not in latest_cache:
                latest_cache[ch] = _get_latest_block(url)
            t0, t1 = _month_bounds(ym)
            try:
                b0 = _find_block_at_ts(url, t0, latest_cache[ch])
                b1 = _find_block_at_ts(url, t1, latest_cache[ch])
                txs = _fetch_contract_transfers(url, meta["address"], b0, b1, max_pages=500)
            except Exception as e:
                log.warning("  [%s %s %s] error: %s", ch, ym, tok, e)
                continue
            if not txs:
                continue
            st = _decode_asset_transfer_stats(txs)
            t_usd = _to_usd(st["transfer_vol_local"], cur, fx)
            m_usd = _to_usd(st["mint_vol_local"], cur, fx)
            b_usd = _to_usd(st["burn_vol_local"], cur, fx)
            rows_map[f"{ym}|{ch}|{tok}"] = {
                "month": ym, "chain": ch, "token": tok, "currency": cur,
                "transfers": st["transfers"],
                "active_senders": st["active_senders"],
                "active_receivers": st["active_receivers"],
                "transfer_vol_usd": round(t_usd, 2),
                "mint_vol_usd": round(m_usd, 2),
                "burn_vol_usd": round(b_usd, 2),
                "net_mint_usd": round(m_usd - b_usd, 2),
            }
            done_n += 1
            payload = _rebuild_and_publish(s3, bucket, rows_map)
            log.info("  UNCAP [%s %s %s] 40,000 -> %d txs ($%.2f) | global=$%.2f", ch, ym, tok, st["transfers"], t_usd, payload["totals"]["total_transfer_vol_usd"])
        log.info("UNCAP BATCH DONE: %d rows upgraded", done_n)
        return

    # === HISTORICAL BACKFILL MODE (alchemy_getAssetTransfers) ===
    target_months = _recent_months(months)
    if only_new:
        present = {(r["chain"], r["token"]) for r in rows_map.values()}
        filtered = {}
        for ch, items in by_chain_cfg.items():
            new_items = [it for it in items if (ch, it["token_name"]) not in present]
            if new_items:
                filtered[ch] = new_items
        by_chain_cfg = filtered
        log.info("BACKFILL (only_new=True): %d chains with new tokens: %s", len(by_chain_cfg), {k: len(v) for k, v in by_chain_cfg.items()})
    log.info("BACKFILL: %d months (%s -> %s) across %s (max_chunks=%s)", months, target_months[-1], target_months[0], sorted(by_chain_cfg.keys()), max_chunks or "all")
    chunks_done = 0

    for ch, items in sorted(by_chain_cfg.items()):
        if max_chunks > 0 and chunks_done >= max_chunks:
            log.info("Reached max_chunks=%d — stopping cleanly for next scheduled run", max_chunks)
            return
        url = _rpc_url(ch, api_key)
        if not url:
            continue
        if max_tokens_per_chain > 0:
            items = items[:max_tokens_per_chain]
        try:
            latest = _get_latest_block(url)
        except Exception as e:
            log.warning("[%s] skipped (latest block error): %s", ch, e)
            continue

        for ym in target_months:
            if max_chunks > 0 and chunks_done >= max_chunks:
                log.info("Reached max_chunks=%d — stopping cleanly for next scheduled run", max_chunks)
                return
            bf_key = f"{ch}|{ym}"
            if not only_new and not ignore_checkpoints and done_bf.get(bf_key):
                continue
            t0, t1 = _month_bounds(ym)
            try:
                b0 = _find_block_at_ts(url, t0, latest)
                b1 = _find_block_at_ts(url, t1, latest)
            except Exception as e:
                log.warning("[%s %s] block search error: %s", ch, ym, e)
                continue
            if b0 >= b1:
                done_bf[bf_key] = True
                continue

            log.info("[%s %s] blocks %d -> %d (%d contracts)", ch, ym, b0, b1, len(items))
            hits = 0
            for item in items:
                addr = item["address"]
                tok = item["token_name"]
                cur = item["currency"]
                try:
                    txs = _fetch_contract_transfers(url, addr, b0, b1, max_pages=40)
                except Exception as e:
                    log.warning("  [%s %s %s] skipped: %s", ch, ym, tok, e)
                    continue
                if not txs:
                    continue
                st = _decode_asset_transfer_stats(txs, int(item.get("decimals") or 18))
                if st["transfers"] == 0:
                    continue
                hits += 1
                t_usd = _to_usd(st["transfer_vol_local"], cur, fx)
                m_usd = _to_usd(st["mint_vol_local"], cur, fx)
                b_usd = _to_usd(st["burn_vol_local"], cur, fx)
                rows_map[f"{ym}|{ch}|{tok}"] = {
                    "month": ym,
                    "chain": ch,
                    "token": tok,
                    "currency": cur,
                    "transfers": st["transfers"],
                    "active_senders": st["active_senders"],
                    "active_receivers": st["active_receivers"],
                    "transfer_vol_usd": round(t_usd, 2),
                    "mint_vol_usd": round(m_usd, 2),
                    "burn_vol_usd": round(b_usd, 2),
                    "net_mint_usd": round(m_usd - b_usd, 2),
                }
            done_bf[bf_key] = True
            chunks_done += 1
            _r2_put_json(s3, bucket, BACKFILL_KEY, done_bf)
            payload = _rebuild_and_publish(s3, bucket, rows_map)
            log.info("[%s %s] CHECKPOINT SAVED (%d active tokens | global vol=$%.2f | chunk %d)", ch, ym, hits, payload["totals"]["total_transfer_vol_usd"], chunks_done)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--mode", choices=["daily", "backfill", "uncap"], default="daily")
    p.add_argument("--months", type=int, default=12)
    p.add_argument("--chains", type=str, default="")
    p.add_argument("--max-tokens-per-chain", type=int, default=0)
    p.add_argument("--max-chunks", type=int, default=0)
    p.add_argument("--only-new", action="store_true")
    p.add_argument("--ignore-checkpoints", action="store_true")
    args = p.parse_args()
    cf = [x.strip() for x in args.chains.split(",") if x.strip()] if args.chains else None
    run(args.mode, args.months, cf, args.max_tokens_per_chain, args.max_chunks, args.only_new, args.ignore_checkpoints)


if __name__ == "__main__":
    main()
