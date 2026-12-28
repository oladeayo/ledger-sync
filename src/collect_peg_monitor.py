"""Standalone African local-stablecoin Peg Health & DEX Pool TVL collector.

Polls free DexScreener token endpoints against live official mid-market FX
(open.er-api.com) to publish:
  - Per-token DEX price vs official FX rate (deviation in bps)
  - Rolling 30-day average |dev| bps, worst deviation, and days > 100 bps (1%)
  - Highest-liquidity pool details & total tracked pool TVL (USD)

Publishes to:
  public/stablecoins/peg.json
"""

from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

from .r2 import get_bucket, load_env, load_state, make_s3, save_state, sync_config_from_r2

log = logging.getLogger("ledger-sync.peg")
ROOT = Path(__file__).resolve().parent.parent


def _fetch_official_usd_per_unit() -> dict[str, float]:
    rates: dict[str, float] = {}
    try:
        r = requests.get("https://open.er-api.com/v6/latest/USD", timeout=15)
        r.raise_for_status()
        local_per_usd = r.json().get("rates") or {}
        for code, val in local_per_usd.items():
            if val and float(val) > 0:
                rates[code.upper()] = 1.0 / float(val)
    except Exception as exc:
        log.warning("FX fetch failed: %s", exc)
    return rates


def _best_dex_pool(address: str) -> dict | None:
    try:
        r = requests.get(
            f"https://api.dexscreener.com/latest/dex/tokens/{address}",
            headers={"User-Agent": "AfricaChainIndex/1.0"},
            timeout=15,
        )
        if r.status_code != 200:
            return None
        pairs = r.json().get("pairs") or []
        if not isinstance(pairs, list) or not pairs:
            return None
        valid = []
        for p in pairs:
            price = p.get("priceUsd")
            liq = float((p.get("liquidity") or {}).get("usd") or 0.0)
            if price is not None and float(price) > 0 and liq >= 500:
                valid.append((liq, p))
        if not valid:
            return None
        valid.sort(key=lambda x: -x[0])
        return valid[0][1]
    except Exception:
        return None


def collect_peg_monitor(sync_config: bool = False, upload: bool = True) -> dict:
    env = load_env(ROOT / ".env")
    s3 = make_s3(env) if (upload or sync_config) else None
    bucket = get_bucket(env) if s3 is not None else ""
    if sync_config and s3 is not None:
        sync_config_from_r2(s3, bucket, ROOT / "config")

    cfg_path = ROOT / "config" / "stablecoins.json"
    if not cfg_path.exists():
        log.warning("config/stablecoins.json missing; aborting peg monitor.")
        return {}
    cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
    tokens = cfg if isinstance(cfg, list) else (cfg.get("tokens") or [])

    fx_usd = _fetch_official_usd_per_unit()
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    today = now_iso[:10]

    # Pick best pool across all deployments of each logical token
    best_by_token: dict[str, dict] = {}
    pools_list: list[dict] = []
    seen_pair_addrs: set[str] = set()

    for tok in tokens:
        name = tok["token_name"]
        addr = tok["address"]
        currency = tok["currency"].upper()
        official = fx_usd.get(currency)
        if not official or official <= 0:
            continue

        pool = _best_dex_pool(addr)
        time.sleep(0.25)
        if not pool:
            continue

        pair_addr = str(pool.get("pairAddress") or "").lower()
        dex_price = float(pool.get("priceUsd") or 0.0)
        liq_usd = round(float((pool.get("liquidity") or {}).get("usd") or 0.0), 2)
        vol_24h = round(float((pool.get("volume") or {}).get("h24") or 0.0), 2)
        dev_bps = round(((dex_price - official) / official) * 10000.0, 1)

        if pair_addr and pair_addr not in seen_pair_addrs:
            seen_pair_addrs.add(pair_addr)
            pools_list.append(
                {
                    "token_name": name,
                    "currency": currency,
                    "chain": str(pool.get("chainId") or tok["chain"]),
                    "dex_id": str(pool.get("dexId") or "unknown"),
                    "pair_address": pair_addr,
                    "pair_label": f"{(pool.get('baseToken') or {}).get('symbol', name)}/{(pool.get('quoteToken') or {}).get('symbol', 'USD')}",
                    "liquidity_usd": liq_usd,
                    "volume_24h_usd": vol_24h,
                    "price_usd": dex_price,
                    "url": pool.get("url"),
                }
            )

        prev = best_by_token.get(name)
        if prev is None or liq_usd > prev["pool_liquidity_usd"]:
            best_by_token[name] = {
                "token_name": name,
                "currency": currency,
                "chain": str(pool.get("chainId") or tok["chain"]),
                "dex_id": str(pool.get("dexId") or "unknown"),
                "dex_price_usd": dex_price,
                "official_price_usd": round(official, 8),
                "deviation_bps": dev_bps,
                "abs_deviation_bps": abs(dev_bps),
                "is_depeg_1pct": abs(dev_bps) > 100.0,
                "pool_liquidity_usd": liq_usd,
                "pool_volume_24h_usd": vol_24h,
                "pair_url": pool.get("url"),
            }

    # Update rolling 90-day daily peg history in R2 state
    hist_state = load_state(s3, bucket, "stablecoins/peg_history") if s3 is not None else {}
    rows = [r for r in hist_state.get("rows", []) if r.get("date") != today]
    rows.append(
        {
            "date": today,
            "tokens": {k: v["deviation_bps"] for k, v in best_by_token.items()},
        }
    )
    rows.sort(key=lambda r: r["date"])
    rows = rows[-90:]

    last_30 = rows[-30:]
    token_rows: list[dict] = []
    for name, info in sorted(best_by_token.items(), key=lambda kv: -kv[1]["pool_liquidity_usd"]):
        devs = [float(r["tokens"][name]) for r in last_30 if name in (r.get("tokens") or {})]
        avg_abs = round(sum(abs(d) for d in devs) / len(devs), 1) if devs else info["abs_deviation_bps"]
        worst = round(max(devs, key=lambda d: abs(d)), 1) if devs else info["deviation_bps"]
        days_over = sum(1 for d in devs if abs(d) > 100.0)
        token_rows.append(
            {
                **info,
                "avg_abs_dev_30d_bps": avg_abs,
                "worst_dev_30d_bps": worst,
                "days_over_1pct_30d": days_over,
                "days_measured_30d": len(devs),
            }
        )

    pools_list.sort(key=lambda x: -x["liquidity_usd"])
    total_tvl = round(sum(p["liquidity_usd"] for p in pools_list), 2)

    payload = {
        "updated_at": now_iso,
        "tokens_count": len(token_rows),
        "total_pool_tvl_usd": total_tvl,
        "note": "DEX pool spot prices polled from DexScreener against live mid-market FX (open.er-api.com). Positive bps = trading above official rate.",
        "tokens": token_rows,
        "pools": pools_list[:20],
        "history_30d": last_30,
    }

    if upload and s3 is not None:
        save_state(s3, bucket, "stablecoins/peg_history", {"updated_at": now_iso, "rows": rows})
        key = "public/stablecoins/peg.json"
        s3.put_object(
            Bucket=bucket,
            Key=key,
            Body=json.dumps(payload, separators=(",", ":")).encode("utf-8"),
            ContentType="application/json; charset=utf-8",
            CacheControl="public, max-age=300, s-maxage=300",
        )
        log.info("Uploaded %s (%d tokens, $%s tracked pool TVL)", key, len(token_rows), f"{total_tvl:,.2f}")
    return payload


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    collect_peg_monitor(sync_config=True, upload=True)
