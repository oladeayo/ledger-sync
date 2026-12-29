"""Blind Solana SPL local stablecoin transfer activity collector via Helius Enhanced API.

Reads Solana mints from R2 (config/global_stablecoins.json + config/stablecoins.json)
and merges monthly metrics (transfers, active_senders, active_receivers, transfer_vol_usd,
mint_vol_usd, burn_vol_usd, net_mint_usd) into the shared global_activity_rows.json and
republishes public/global-stablecoins/activity_history.json.

Zero token names, mints, or API keys live in this repository.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import time
import urllib.request
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from .collect_global_activity import (
    AFRICA_CONFIG_KEY,
    CONFIG_KEY,
    RAW_ROWS_KEY,
    _load_fx,
    _r2_get_json,
    _r2_put_json,
    _rebuild_and_publish,
    _to_usd,
)
from .r2 import get_bucket, load_env, make_s3

log = logging.getLogger("ledger-sync.solana-activity")

SOL_CURSOR_KEY = "private/state/solana_activity_cursor.json"
HEADERS = {"User-Agent": "Mozilla/5.0"}


def _load_solana_configs(s3, bucket: str) -> list[dict]:
    g = _r2_get_json(s3, bucket, CONFIG_KEY, [])
    af = _r2_get_json(s3, bucket, AFRICA_CONFIG_KEY, [])
    af_items = af.get("tokens") or af.get("deployments") or [] if isinstance(af, dict) else (af if isinstance(af, list) else [])

    seen: set[str] = set()
    out: list[dict] = []
    for item in (af_items + g):
        if not isinstance(item, dict):
            continue
        ch = (item.get("chain") or "").lower().strip()
        if ch != "solana":
            continue
        mint = (item.get("address") or "").strip()
        if not mint or mint.startswith("0x") or mint.startswith("defillama:") or mint in seen:
            continue
        seen.add(mint)
        out.append({
            "token_name": item.get("token_name") or item.get("symbol") or "",
            "currency": (item.get("currency") or item.get("fiat_symbol") or "").upper(),
            "address": mint,
        })
    return out


def _fetch_helius_page(mint: str, api_key: str, before: str | None = None, limit: int = 100) -> list[dict]:
    url = f"https://api.helius.xyz/v0/addresses/{mint}/transactions?api-key={api_key}&limit={limit}"
    if before:
        url += f"&before={before}"
    req = urllib.request.Request(url, headers=HEADERS)
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=25) as r:
                return json.loads(r.read().decode("utf-8")) or []
        except Exception as e:
            if attempt == 2:
                raise
            time.sleep(0.8 * (attempt + 1))
    return []


def run(max_pages_per_mint: int = 25, lookback_days: int = 365, only_tokens: list[str] | None = None, reset_cursor: bool = False) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-7s | %(message)s", datefmt="%H:%M:%S")
    env_path = Path(r"c:\Users\User\Desktop\Africa Chain Index\pipeline\.env")
    if env_path.exists():
        for k, v in load_env(env_path).items():
            os.environ.setdefault(k, v)
    api_key = os.environ.get("HELIUS_API_KEY", "").strip()
    if not api_key:
        raise RuntimeError("HELIUS_API_KEY missing")

    env = dict(os.environ)
    bucket = get_bucket(env)
    s3 = make_s3(env)

    mints = _load_solana_configs(s3, bucket)
    if only_tokens:
        allow = {t.lower() for t in only_tokens}
        mints = [m for m in mints if m["token_name"].lower() in allow]

    fx = _load_fx()
    rows_map: dict[str, dict] = _r2_get_json(s3, bucket, RAW_ROWS_KEY, {})
    cursors: dict[str, str] = _r2_get_json(s3, bucket, SOL_CURSOR_KEY, {})

    cutoff_ts = int(datetime.now(timezone.utc).timestamp()) - (lookback_days * 86400)
    log.info("SOLANA ACTIVITY: %d mints | max_pages=%d | lookback=%dd", len(mints), max_pages_per_mint, lookback_days)

    updated_any = False
    for m in mints:
        mint = m["address"]
        tok = m["token_name"]
        cur = m["currency"]
        stop_sig = None if reset_cursor else cursors.get(mint)
        before: str | None = None
        newest_sig: str | None = None
        buckets = defaultdict(lambda: {"transfers": 0, "senders": set(), "receivers": set(), "vol": 0.0, "mint": 0.0, "burn": 0.0})
        seen_sigs = 0

        for page in range(max_pages_per_mint):
            try:
                txs = _fetch_helius_page(mint, api_key, before=before, limit=100)
            except Exception as e:
                log.warning("  [%s] Helius error page %d: %s", tok, page, e)
                break
            if not txs:
                break
            hit_stop = False
            for tx in txs:
                sig = tx.get("signature") or ""
                if not newest_sig and sig:
                    newest_sig = sig
                if stop_sig and sig == stop_sig:
                    hit_stop = True
                    break
                ts = int(tx.get("timestamp") or 0)
                if ts < cutoff_ts:
                    hit_stop = True
                    break
                seen_sigs += 1
                ym = datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m")
                b = buckets[ym]
                for tt in (tx.get("tokenTransfers") or []):
                    if tt.get("mint") != mint:
                        continue
                    amt = float(tt.get("tokenAmount") or 0.0)
                    if amt <= 0:
                        continue
                    frm = (tt.get("fromUserAccount") or "").strip()
                    to = (tt.get("toUserAccount") or "").strip()
                    b["transfers"] += 1
                    if frm:
                        b["senders"].add(frm)
                    if to:
                        b["receivers"].add(to)
                    if not frm:
                        b["mint"] += amt
                    elif not to:
                        b["burn"] += amt
                    else:
                        b["vol"] += amt
            if hit_stop:
                break
            before = txs[-1].get("signature")
            if not before:
                break
            time.sleep(0.12)

        if newest_sig:
            cursors[mint] = newest_sig

        if not buckets:
            log.info("  [%s] 0 new transfers", tok)
            continue

        for ym, b in buckets.items():
            rk = f"{ym}|solana|{tok}"
            if reset_cursor:
                rows_map[rk] = {
                    "month": ym, "chain": "solana", "token": tok, "currency": cur,
                    "transfers": b["transfers"],
                    "active_senders": len(b["senders"]),
                    "active_receivers": len(b["receivers"]),
                    "transfer_vol_usd": round(_to_usd(b["vol"], cur, fx), 2),
                    "mint_vol_usd": round(_to_usd(b["mint"], cur, fx), 2),
                    "burn_vol_usd": round(_to_usd(b["burn"], cur, fx), 2),
                    "net_mint_usd": round(_to_usd(b["mint"], cur, fx) - _to_usd(b["burn"], cur, fx), 2),
                }
                continue
            prev = rows_map.get(rk, {
                "month": ym, "chain": "solana", "token": tok, "currency": cur,
                "transfers": 0, "active_senders": 0, "active_receivers": 0,
                "transfer_vol_usd": 0.0, "mint_vol_usd": 0.0, "burn_vol_usd": 0.0, "net_mint_usd": 0.0,
            })
            t_usd = _to_usd(b["vol"], cur, fx)
            m_usd = _to_usd(b["mint"], cur, fx)
            bn_usd = _to_usd(b["burn"], cur, fx)
            prev["transfers"] = int(prev["transfers"]) + b["transfers"]
            prev["active_senders"] = max(int(prev["active_senders"]), len(b["senders"]))
            prev["active_receivers"] = max(int(prev["active_receivers"]), len(b["receivers"]))
            prev["transfer_vol_usd"] = round(float(prev["transfer_vol_usd"]) + t_usd, 2)
            prev["mint_vol_usd"] = round(float(prev["mint_vol_usd"]) + m_usd, 2)
            prev["burn_vol_usd"] = round(float(prev["burn_vol_usd"]) + bn_usd, 2)
            prev["net_mint_usd"] = round(float(prev["mint_vol_usd"]) - float(prev["burn_vol_usd"]), 2)
            rows_map[rk] = prev
        updated_any = True
        log.info("  [%s] +%d txs across %d months", tok, sum(b["transfers"] for b in buckets.values()), len(buckets))

    _r2_put_json(s3, bucket, SOL_CURSOR_KEY, cursors)
    if updated_any:
        payload = _rebuild_and_publish(s3, bucket, rows_map)
        log.info("SOLANA DONE -> chains=%s | global vol=$%.2f", payload["chains_covered"], payload["totals"]["total_transfer_vol_usd"])


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--max-pages", type=int, default=25)
    p.add_argument("--lookback-days", type=int, default=365)
    p.add_argument("--tokens", type=str, default="")
    p.add_argument("--reset-cursor", action="store_true")
    args = p.parse_args()
    only = [x.strip() for x in args.tokens.split(",") if x.strip()] if args.tokens else None
    run(args.max_pages, args.lookback_days, only, args.reset_cursor)


if __name__ == "__main__":
    main()
