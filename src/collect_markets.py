"""Generic prediction-market catalog collector -> R2 public JSON.

All endpoint URLs and output IDs live in private R2 config/markets.json.
API keys are supplied via environment variables (never committed).
"""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

import requests

from .r2 import get_bucket, load_env, make_s3, sync_config_from_r2

log = logging.getLogger("ledger-sync.markets")
ROOT = Path(__file__).resolve().parent.parent


def _num(v) -> float:
    try:
        return round(float(v or 0.0), 2)
    except (TypeError, ValueError):
        return 0.0


def _int(v) -> int:
    try:
        return int(float(v or 0))
    except (TypeError, ValueError):
        return 0


def _fetch_events(api_url: str, key_header: str, api_key: str, limit: int = 50, max_pages: int = 10) -> list[dict]:
    headers = {"User-Agent": "Mozilla/5.0"}
    if api_key and key_header:
        headers[key_header] = api_key

    items: list[dict] = []
    seen: set[str] = set()
    page = 1
    while page <= max_pages:
        resp = requests.get(api_url, params={"limit": limit, "page": page}, headers=headers, timeout=25)
        resp.raise_for_status()
        data = resp.json()
        batch = data.get("events") or []
        if not batch:
            break
        added = 0
        for ev in batch:
            eid = str(ev.get("id") or "")
            if not eid or eid in seen:
                continue
            seen.add(eid)
            added += 1
            items.append(ev)
        pg = data.get("pagination") or {}
        total_pages = _int(pg.get("totalPages") or pg.get("total_pages") or 0)
        if added == 0 or (total_pages and page >= total_pages) or len(batch) < min(limit, 20):
            break
        if not pg.get("hasNext", True):
            break
        page += 1
    return items


def collect_markets(sync_config: bool = False, upload: bool = True) -> None:
    env = load_env(ROOT / ".env")
    bucket = get_bucket(env)
    s3 = make_s3(env)

    if sync_config:
        n = sync_config_from_r2(s3, bucket, ROOT / "config")
        log.info("Synced %d config files from R2", n)

    cfg_path = ROOT / "config" / "markets.json"
    if not cfg_path.exists():
        log.warning("No config/markets.json found; skipping markets collection.")
        return

    configs = json.loads(cfg_path.read_text(encoding="utf-8"))
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    for src_key, cfg in configs.items():
        api_url = cfg["api_url"]
        key_env = cfg.get("api_key_env", "MARKETS_API_KEY")
        api_key = os.environ.get(key_env) or env.get(key_env, "")
        key_header = cfg.get("api_key_header", "X-Public-Key")
        out_id = cfg["output_id"]
        app_base = cfg.get("app_base_url", "").rstrip("/")
        limit = int(cfg.get("limit", 50))
        max_pages = int(cfg.get("max_pages", 10))

        raw_events = _fetch_events(api_url, key_header, api_key, limit=limit, max_pages=max_pages)
        events = []
        by_category: dict[str, int] = {}
        by_status: dict[str, int] = {}
        total_orders = 0
        total_liquidity = 0.0
        total_volume = 0.0

        for ev in raw_events:
            eid = str(ev.get("id") or "")
            cat = str(ev.get("category") or "OTHER").upper()
            status = str(ev.get("status") or "unknown").lower()
            orders = _int(ev.get("totalOrders"))
            liq = _num(ev.get("liquidity"))
            vol = _num(ev.get("totalVolume"))

            by_category[cat] = by_category.get(cat, 0) + 1
            by_status[status] = by_status.get(status, 0) + 1
            total_orders += orders
            total_liquidity += liq
            total_volume += vol

            events.append(
                {
                    "id": eid,
                    "title": ev.get("title") or "",
                    "slug": ev.get("slug") or "",
                    "url": f"{app_base}/{eid}" if app_base and eid else "",
                    "category": cat,
                    "status": status,
                    "type": ev.get("type") or "",
                    "engine": ev.get("engine") or "",
                    "total_volume": vol,
                    "total_orders": orders,
                    "liquidity": liq,
                    "created_at": ev.get("createdAt"),
                    "resolution_date": ev.get("resolutionDate"),
                    "resolved_at": ev.get("resolvedAt"),
                    "description": ev.get("description") or "",
                    "resolution_source": ev.get("resolutionSource") or "",
                }
            )

        events.sort(key=lambda x: (-x["total_orders"], -x["liquidity"]))
        payload = {
            "id": out_id,
            "updated_at": now_iso,
            "totals": {
                "events_count": len(events),
                "open_events": by_status.get("open", 0),
                "total_orders": total_orders,
                "total_liquidity": round(total_liquidity, 2),
                "total_volume": round(total_volume, 2),
            },
            "by_category": [{"category": k, "count": v} for k, v in sorted(by_category.items(), key=lambda x: -x[1])],
            "by_status": [{"status": k, "count": v} for k, v in sorted(by_status.items(), key=lambda x: -x[1])],
            "events": events,
        }

        if upload:
            key = f"public/products/{out_id}.json"
            s3.put_object(
                Bucket=bucket,
                Key=key,
                Body=json.dumps(payload, separators=(",", ":")).encode("utf-8"),
                ContentType="application/json; charset=utf-8",
                CacheControl="public, max-age=300, s-maxage=300",
            )
            log.info("Uploaded %s (%d events, %d orders, $%s liquidity)", key, len(events), total_orders, f"{total_liquidity:,.2f}")
