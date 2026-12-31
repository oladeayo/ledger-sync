"""Build rich public & private JSON snapshots from curated Parquet in R2.

Honors each project's `visibility` field in config/projects.json:
  - "public"  -> uploaded to public/products/<id>.json and included in public/overview.json
  - "private" -> uploaded to private/products/<id>.json only (and deletes any stale public copy)
"""

from __future__ import annotations

import json
import logging
import math
import os
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import duckdb
import pyarrow as pa
import requests
from botocore.exceptions import ClientError

from .r2 import get_bucket, load_env, make_s3, sync_config_from_r2

log = logging.getLogger("ledger-sync.snapshots")

ROOT = Path(__file__).resolve().parent.parent
CACHE = ROOT / ".cache" / "curated"
FX_CACHE = ROOT / ".cache" / "fx_prices.json"
OUT = ROOT / "out"
CURATED_PREFIX = "curated/"


def _money(v) -> float:
    return round(float(v or 0.0), 2)


def _pct(part: float, total: float) -> float:
    if not total:
        return 0.0
    return round((part / total) * 100.0, 2)


def _iso(v):
    if v is None:
        return None
    if isinstance(v, datetime):
        if v.tzinfo is None:
            v = v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    if isinstance(v, date):
        return v.isoformat()
    return str(v)


def _clean(v):
    if isinstance(v, (datetime, date)):
        return _iso(v)
    if isinstance(v, Decimal):
        return float(v)
    if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
        return None
    if isinstance(v, list):
        return [_clean(x) for x in v]
    if isinstance(v, dict):
        return {k: _clean(x) for k, x in v.items()}
    return v


def _query(con, sql: str, params=None) -> list[dict]:
    cur = con.execute(sql, params or [])
    cols = [d[0] for d in cur.description]
    return [_clean(dict(zip(cols, row))) for row in cur.fetchall()]


def _growth_pct(cur: float, prev: float):
    if not prev:
        return None
    return round(((cur - prev) / prev) * 100.0, 2)


def sync_curated_cache(s3, bucket: str) -> list[Path]:
    keys = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=CURATED_PREFIX):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
                keys[obj["Key"]] = obj["Size"]

    todo = [
        (k, sz)
        for k, sz in keys.items()
        if not ((CACHE / k).exists() and (CACHE / k).stat().st_size == sz)
    ]

    if CACHE.exists():
        for path in CACHE.rglob("*.parquet"):
            rel = path.relative_to(CACHE).as_posix()
            if rel not in keys:
                path.unlink()

    def fetch(item):
        key, _ = item
        dest = CACHE / key
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_suffix(".tmp")
        s3.download_file(bucket, key, str(tmp))
        tmp.replace(dest)

    if todo:
        t0 = time.time()
        with ThreadPoolExecutor(max_workers=24) as pool:
            list(pool.map(fetch, todo))
        log.info("Synced %d new Parquet files in %.1fs", len(todo), time.time() - t0)
    log.info("Cache has %d curated Parquet files", len(keys))
    return sorted(CACHE.rglob("*.parquet"))


FX_TOKEN_TO_FIAT = {
    # African local-currency stablecoins
    "CNGN": "NGN",
    "NGNC": "NGN",
    "NGNM": "NGN",
    "CKES": "KES",
    "KESM": "KES",
    "CZAR": "ZAR",
    "ZARM": "ZAR",
    "ZARP": "ZAR",
    "ZARU": "ZAR",
    "CGHS": "GHS",
    "GHSM": "GHS",
    "NTZS": "TZS",
    "EXOF": "XOF",
    "XOFM": "XOF",
    # Non-African local-currency stablecoins
    "BRLA": "BRL",
    "WBRL": "BRL",
    "BRS": "BRL",
    "IDRX": "IDR",
    "WARS": "ARS",
    "WMXN": "MXN",
    "WCOP": "COP",
    "COPM": "COP",
    "JPYDF": "JPY",
    "AUDD": "AUD",
    "AUDX": "AUD",
    "MYRC": "MYR",
    "VGBP": "GBP",
    "VCHF": "CHF",
    # Crypto
    "ETH": "ETH",
    "WETH": "ETH",
}


def _load_fx_table(s3, bucket: str) -> tuple[dict[str, dict[str, float]], dict[str, float]]:
    """Load daily USD-per-fiat rates for all African currencies from R2 + live fallback."""
    table: dict[str, dict[str, float]] = {}
    if s3:
        try:
            obj = s3.get_object(Bucket=bucket, Key="state/fx_prices.json")
            raw = obj["Body"].read()
            FX_CACHE.parent.mkdir(parents=True, exist_ok=True)
            FX_CACHE.write_bytes(raw)
            parsed = json.loads(raw.decode("utf-8"))
            for sym, days in parsed.items():
                if isinstance(days, dict) and days:
                    table[sym.upper()] = {k: float(v) for k, v in days.items()}
        except Exception as exc:
            log.warning("Could not load state/fx_prices.json from R2: %s", type(exc).__name__)
    if not table and FX_CACHE.exists():
        try:
            parsed = json.loads(FX_CACHE.read_text(encoding="utf-8"))
            for sym, days in parsed.items():
                if isinstance(days, dict) and days:
                    table[sym.upper()] = {k: float(v) for k, v in days.items()}
        except Exception:
            pass

    fallbacks: dict[str, float] = {sym: days[max(days)] for sym, days in table.items() if days}
    try:
        resp = requests.get("https://open.er-api.com/v6/latest/USD", timeout=10)
        if resp.status_code == 200:
            rates = resp.json().get("rates") or {}
            for sym in set(FX_TOKEN_TO_FIAT.values()):
                if sym == "ETH":
                    continue
                units_per_usd = float(rates.get(sym) or 0.0)
                if units_per_usd > 0:
                    fallbacks[sym] = 1.0 / units_per_usd
    except Exception:
        pass
    try:
        resp = requests.get("https://api.coinbase.com/v2/prices/ETH-USD/spot", timeout=10)
        if resp.status_code == 200:
            eth_spot = float((resp.json().get("data") or {}).get("amount") or 0.0)
            if eth_spot > 0:
                fallbacks["ETH"] = eth_spot
    except Exception:
        pass
    return table, fallbacks


def _register_fx_tables(con, fx_table: dict[str, dict[str, float]], fallbacks: dict[str, float]) -> None:
    con.register(
        "_fx_map",
        pa.table({
            "token": list(FX_TOKEN_TO_FIAT.keys()),
            "fiat": list(FX_TOKEN_TO_FIAT.values()),
        }),
    )

    fiats, days, rates = [], [], []
    for sym, day_map in fx_table.items():
        for day, rate in day_map.items():
            fiats.append(sym)
            days.append(day)
            rates.append(float(rate))
    con.register(
        "_fx_daily",
        pa.table({"fiat": pa.array(fiats, type=pa.string()), "day": pa.array(days, type=pa.string()), "usd_per_unit": pa.array(rates, type=pa.float64())}),
    )

    con.register(
        "_fx_fallback",
        pa.table({
            "fiat": pa.array(list(fallbacks.keys()), type=pa.string()),
            "usd_per_unit": pa.array(list(fallbacks.values()), type=pa.float64()),
        }),
    )


def _project_meta(projects_cfg: dict) -> dict[str, dict]:
    meta: dict[str, dict] = {}
    for cfg in projects_cfg.values():
        pid = cfg["project_id"]
        vis = cfg.get("visibility", "public")
        chains = {"solana"} if cfg.get("kind") == "solana" else (
            {"tron"} if cfg.get("kind") == "tron" else set(cfg.get("networks", []))
        )
        if pid not in meta:
            meta[pid] = {
                "name": cfg.get("name", pid.title()),
                "visibility": vis,
                "category": cfg.get("category", "other"),
                "chains": set(chains),
                "exclude_counterparties": {a.lower() for a in cfg.get("exclude_counterparties", [])},
                "exclude_tokens": {t.upper() for t in cfg.get("exclude_tokens_from_inflow", [])},
                "retail_cap_usd": float(cfg.get("retail_cap_usd", 5000.0)),
                "methodology": dict(cfg.get("methodology", {})),
                "historical_chain_scale": dict(cfg.get("historical_chain_scale", {})),
                "historical_scale_before": cfg.get("historical_scale_before"),
                "show_deposit_frequency": bool(cfg.get("show_deposit_frequency", True)),
                "frequency_tiers": cfg.get("frequency_tiers", "standard"),
            }
        else:
            if vis == "private":
                meta[pid]["visibility"] = "private"
            meta[pid]["chains"].update(chains)
            meta[pid]["exclude_counterparties"].update(a.lower() for a in cfg.get("exclude_counterparties", []))
            meta[pid]["exclude_tokens"].update(t.upper() for t in cfg.get("exclude_tokens_from_inflow", []))
            if "retail_cap_usd" in cfg:
                meta[pid]["retail_cap_usd"] = float(cfg["retail_cap_usd"])
            if cfg.get("methodology"):
                meta[pid]["methodology"].update(cfg["methodology"])
            if cfg.get("historical_chain_scale"):
                meta[pid]["historical_chain_scale"].update(cfg["historical_chain_scale"])
            if cfg.get("historical_scale_before"):
                meta[pid]["historical_scale_before"] = cfg["historical_scale_before"]
            if "show_deposit_frequency" in cfg:
                meta[pid]["show_deposit_frequency"] = bool(cfg["show_deposit_frequency"])
            if "frequency_tiers" in cfg:
                meta[pid]["frequency_tiers"] = cfg["frequency_tiers"]
    return meta


def _compute_deposit_frequency(con, last_day: date, start_date: date | None, tiers_mode: str = "standard") -> list[dict]:
    where_date = f"AND CAST(block_time AS DATE) >= DATE '{start_date.isoformat()}'" if start_date else ""
    start_30 = last_day - timedelta(days=29)
    if tiers_mode == "compact":
        tier_case = """
            CASE
                WHEN dep_count = 1 THEN '1 deposit (one-time)'
                WHEN dep_count = 2 THEN '2 deposits'
                WHEN dep_count BETWEEN 3 AND 5 THEN '3-5 deposits'
                WHEN dep_count BETWEEN 6 AND 10 THEN '6-10 deposits'
                ELSE '11+ deposits'
            END AS tier,
            CASE
                WHEN dep_count = 1 THEN 1
                WHEN dep_count = 2 THEN 2
                WHEN dep_count BETWEEN 3 AND 5 THEN 3
                WHEN dep_count BETWEEN 6 AND 10 THEN 4
                ELSE 5
            END AS sort_order,
        """
    else:
        tier_case = """
            CASE
                WHEN dep_count = 1 THEN '1 deposit (one-time)'
                WHEN dep_count = 2 THEN '2 deposits'
                WHEN dep_count BETWEEN 3 AND 5 THEN '3-5 deposits'
                WHEN dep_count BETWEEN 6 AND 10 THEN '6-10 deposits'
                WHEN dep_count BETWEEN 11 AND 25 THEN '11-25 deposits'
                ELSE '26+ deposits'
            END AS tier,
            CASE
                WHEN dep_count = 1 THEN 1
                WHEN dep_count = 2 THEN 2
                WHEN dep_count BETWEEN 3 AND 5 THEN 3
                WHEN dep_count BETWEEN 6 AND 10 THEN 4
                WHEN dep_count BETWEEN 11 AND 25 THEN 5
                ELSE 6
            END AS sort_order,
        """

    rows = _query(
        con,
        f"""
        WITH per_wallet AS (
            SELECT
                lower(coalesce(from_owner, '')) AS cp,
                count(*)::BIGINT AS dep_count,
                coalesce(sum(amount_usd), 0) AS lifetime_usd,
                coalesce(avg(amount_usd), 0) AS avg_tx_usd,
                min(CAST(block_time AS DATE)) AS first_day,
                max(CAST(block_time AS DATE)) AS last_day
            FROM _ext
            WHERE direction = 'in'
              AND amount_usd > 0
              AND coalesce(from_owner, '') <> ''
              {where_date}
            GROUP BY 1
        ),
        tiered AS (
            SELECT
                {tier_case}
                lifetime_usd,
                avg_tx_usd,
                CASE WHEN last_day >= DATE '{start_30.isoformat()}' THEN 1 ELSE 0 END AS is_active_30d,
                datediff('day', first_day, last_day) AS span_days
            FROM per_wallet
        )
        SELECT
            tier,
            count(*)::BIGINT AS wallets,
            coalesce(sum(lifetime_usd), 0) AS total_deposited_usd,
            coalesce(median(lifetime_usd), 0) AS median_lifetime_usd,
            coalesce(avg(avg_tx_usd), 0) AS avg_tx_usd,
            coalesce(avg(is_active_30d) * 100.0, 0) AS active_30d_pct,
            coalesce(median(span_days), 0) AS median_span_days
        FROM tiered
        GROUP BY tier, sort_order
        ORDER BY sort_order
        """,
    )
    tot_w = sum(int(r["wallets"] or 0) for r in rows)
    tot_v = sum(float(r["total_deposited_usd"] or 0.0) for r in rows)
    for r in rows:
        r["wallet_share_pct"] = _pct(r["wallets"], tot_w)
        r["total_deposited_usd"] = _money(r["total_deposited_usd"])
        r["volume_share_pct"] = _pct(r["total_deposited_usd"], tot_v)
        r["median_lifetime_usd"] = _money(r["median_lifetime_usd"])
        r["avg_tx_usd"] = _money(r["avg_tx_usd"])
        r["active_30d_pct"] = round(float(r["active_30d_pct"] or 0.0), 1)
        r["median_span_days"] = int(round(float(r["median_span_days"] or 0.0)))
    return rows


def _analyze_product(
    con,
    files: list[str],
    allowed_chains: set[str] | None = None,
    exclude_counterparties: set[str] | None = None,
    exclude_tokens: set[str] | None = None,
    retail_cap_usd: float = 5000.0,
    historical_chain_scale: dict[str, float] | None = None,
    historical_scale_before: str | None = None,
    show_deposit_frequency: bool = True,
    frequency_tiers: str = "standard",
) -> dict | None:
    con.read_parquet(files, union_by_name=True).create_view("_raw_all", replace=True)
    chain_filter_sql = ""
    if allowed_chains:
        quoted = ", ".join(f"'{c.lower()}'" for c in sorted(allowed_chains))
        chain_filter_sql = f"AND lower(coalesce(r.chain, '')) IN ({quoted})"
    excl_sql = ""
    if exclude_counterparties:
        quoted_ex = ", ".join(f"'{a.lower()}'" for a in sorted(exclude_counterparties))
        excl_sql += f" AND lower(coalesce(r.from_owner, '')) NOT IN ({quoted_ex}) AND lower(coalesce(r.to_owner, '')) NOT IN ({quoted_ex})"
    if exclude_tokens:
        quoted_tok = ", ".join(f"'{t.upper()}'" for t in sorted(exclude_tokens))
        excl_sql += f" AND upper(coalesce(r.token, '')) NOT IN ({quoted_tok})"
    scale_expr = "1.0"
    if historical_chain_scale and historical_scale_before:
        whens = " ".join(
            f"WHEN lower(coalesce(r.chain, '')) = '{c.lower()}' THEN {float(f):.6f}"
            for c, f in sorted(historical_chain_scale.items())
        )
        scale_expr = (
            f"CASE WHEN CAST(r.block_time AS DATE) < DATE '{historical_scale_before}' "
            f"THEN CASE {whens} ELSE 1.0 END ELSE 1.0 END"
        )
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE _raw AS
        SELECT
            r.* EXCLUDE (amount_usd),
            (
                CASE
                    WHEN fm.fiat IS NOT NULL
                         AND coalesce(r.amount_usd, 0) = 0
                    THEN r.amount * coalesce(fd.usd_per_unit, fb.usd_per_unit, 0)
                    ELSE coalesce(r.amount_usd, 0)
                END
            ) * ({scale_expr}) AS amount_usd
        FROM (
            SELECT DISTINCT ON (
                lower(coalesce(chain, '')),
                coalesce(tx_id, ''),
                lower(coalesce(monitored_wallet, '')),
                lower(coalesce(direction, '')),
                lower(coalesce(from_owner, '')),
                lower(coalesce(to_owner, '')),
                upper(coalesce(token, '')),
                round(coalesce(amount, 0), 6),
                dup_seq
            ) * EXCLUDE (dup_seq)
            FROM (
                SELECT
                    *,
                    CASE
                        WHEN coalesce(source, '') IN ('evm_fee_scaled', 'celo_fee_scaled')
                        THEN ROW_NUMBER() OVER (
                            PARTITION BY
                                ingested_at,
                                lower(coalesce(chain, '')),
                                coalesce(tx_id, ''),
                                lower(coalesce(monitored_wallet, '')),
                                lower(coalesce(direction, '')),
                                lower(coalesce(from_owner, '')),
                                lower(coalesce(to_owner, '')),
                                upper(coalesce(token, '')),
                                round(coalesce(amount, 0), 6)
                        )
                        ELSE 1
                    END AS dup_seq
                FROM _raw_all
                WHERE coalesce(amount, 0) > 0.01
                  AND coalesce(success, true) = true
            )
            ORDER BY ingested_at DESC
        ) r
        LEFT JOIN _fx_map fm
          ON upper(coalesce(r.token, '')) = fm.token
        LEFT JOIN _fx_daily fd
          ON fm.fiat = fd.fiat AND CAST(r.block_time AS DATE)::VARCHAR = fd.day
        LEFT JOIN _fx_fallback fb
          ON fm.fiat = fb.fiat
        WHERE 1 = 1 {chain_filter_sql} {excl_sql}
        """
    )
    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE _wallets AS
        SELECT DISTINCT lower(monitored_wallet) AS addr
        FROM _raw
        WHERE monitored_wallet IS NOT NULL
        """
    )
    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE _ext AS
        SELECT *
        FROM _raw
        WHERE NOT (
              lower(from_owner) IN (SELECT addr FROM _wallets)
              AND lower(to_owner) IN (SELECT addr FROM _wallets)
          )
        """
    )

    if not con.execute("SELECT count(*) FROM _ext").fetchone()[0]:
        return None

    internal = _query(
        con,
        """
        SELECT
            count(*)::BIGINT AS internal_transfers,
            coalesce(sum(amount_usd), 0) AS internal_volume_usd
        FROM _raw
        WHERE amount > 0
          AND lower(from_owner) IN (SELECT addr FROM _wallets)
          AND lower(to_owner) IN (SELECT addr FROM _wallets)
        """,
    )[0]

    total = _query(
        con,
        f"""
        SELECT
            count(*)::BIGINT AS transfers,
            count(*) FILTER (WHERE direction = 'in')::BIGINT AS transfers_in,
            count(*) FILTER (WHERE direction = 'out')::BIGINT AS transfers_out,
            coalesce(sum(amount_usd) FILTER (WHERE direction = 'in'), 0) AS inflow_usd,
            coalesce(sum(amount_usd) FILTER (WHERE direction = 'in' AND amount_usd <= {retail_cap_usd:.2f}), 0) AS retail_volume_usd,
            count(*) FILTER (WHERE direction = 'in' AND amount_usd <= {retail_cap_usd:.2f})::BIGINT AS retail_transfers,
            coalesce(sum(amount_usd) FILTER (WHERE direction = 'out'), 0) AS outflow_usd,
            coalesce(sum(amount_usd), 0) AS gross_flow_usd,
            coalesce(avg(amount_usd) FILTER (WHERE direction = 'in' AND amount_usd > 0), 0) AS avg_tx_usd,
            coalesce(median(amount_usd) FILTER (WHERE direction = 'in' AND amount_usd > 0), 0) AS median_tx_usd,
            coalesce(max(amount_usd) FILTER (WHERE direction = 'in'), 0) AS max_tx_usd,
            count(DISTINCT monitored_wallet)::BIGINT AS monitored_wallets,
            count(DISTINCT CASE WHEN direction = 'in' THEN from_owner ELSE to_owner END)::BIGINT AS counterparties,
            count(DISTINCT token)::BIGINT AS tokens_count,
            count(DISTINCT chain)::BIGINT AS chains_count,
            count(DISTINCT CAST(block_time AS DATE))::BIGINT AS active_days,
            min(block_time) AS first_block_time,
            max(block_time) AS last_block_time,
            max(ingested_at) AS last_ingested_at
        FROM _ext
        """,
    )[0]

    daily = _query(
        con,
        f"""
        SELECT
            CAST(block_time AS DATE) AS date,
            count(*)::BIGINT AS transfers,
            coalesce(sum(amount_usd) FILTER (WHERE direction = 'in'), 0) AS volume_usd,
            coalesce(sum(amount_usd) FILTER (WHERE direction = 'in' AND amount_usd <= {retail_cap_usd:.2f}), 0) AS retail_volume_usd,
            coalesce(sum(amount_usd) FILTER (WHERE direction = 'in'), 0) AS inflow_usd,
            coalesce(sum(amount_usd) FILTER (WHERE direction = 'out'), 0) AS outflow_usd,
            coalesce(sum(amount_usd), 0) AS gross_flow_usd,
            count(DISTINCT monitored_wallet)::BIGINT AS active_wallets,
            count(DISTINCT CASE WHEN direction = 'in' THEN from_owner ELSE to_owner END)::BIGINT AS active_counterparties
        FROM _ext
        GROUP BY 1
        ORDER BY 1
        """,
    )
    for r in daily:
        for k in ("volume_usd", "retail_volume_usd", "inflow_usd", "outflow_usd", "gross_flow_usd"):
            r[k] = _money(r[k])

    monthly = _query(
        con,
        f"""
        SELECT
            strftime(DATE_TRUNC('month', block_time), '%Y-%m') AS month,
            count(*)::BIGINT AS transfers,
            coalesce(sum(amount_usd) FILTER (WHERE direction = 'in'), 0) AS volume_usd,
            coalesce(sum(amount_usd) FILTER (WHERE direction = 'in' AND amount_usd <= {retail_cap_usd:.2f}), 0) AS retail_volume_usd,
            coalesce(sum(amount_usd) FILTER (WHERE direction = 'in'), 0) AS inflow_usd,
            coalesce(sum(amount_usd) FILTER (WHERE direction = 'out'), 0) AS outflow_usd,
            coalesce(sum(amount_usd), 0) AS gross_flow_usd,
            count(DISTINCT CASE WHEN direction = 'in' THEN from_owner ELSE to_owner END)::BIGINT AS unique_counterparties
        FROM _ext
        GROUP BY 1
        ORDER BY 1
        """,
    )
    prev_m = 0.0
    for r in monthly:
        for k in ("volume_usd", "retail_volume_usd", "inflow_usd", "outflow_usd", "gross_flow_usd"):
            r[k] = _money(r[k])
        r["mom_growth_pct"] = _growth_pct(r["volume_usd"], prev_m)
        prev_m = r["volume_usd"]

    last_day = date.fromisoformat(daily[-1]["date"])
    start_7 = last_day - timedelta(days=6)
    start_prev_7 = start_7 - timedelta(days=7)
    start_30 = last_day - timedelta(days=29)
    start_prev_30 = start_30 - timedelta(days=30)

    vol_7 = sum(r["volume_usd"] for r in daily if date.fromisoformat(r["date"]) >= start_7)
    vol_prev_7 = sum(r["volume_usd"] for r in daily if start_prev_7 <= date.fromisoformat(r["date"]) < start_7)
    tx_7 = sum(r["transfers"] for r in daily if date.fromisoformat(r["date"]) >= start_7)

    vol_30 = sum(r["volume_usd"] for r in daily if date.fromisoformat(r["date"]) >= start_30)
    vol_prev_30 = sum(r["volume_usd"] for r in daily if start_prev_30 <= date.fromisoformat(r["date"]) < start_30)
    tx_30 = sum(r["transfers"] for r in daily if date.fromisoformat(r["date"]) >= start_30)

    active_users_7d = con.execute(
        f"""
        SELECT count(DISTINCT CASE WHEN direction = 'in' THEN from_owner ELSE to_owner END)::BIGINT
        FROM _ext
        WHERE CAST(block_time AS DATE) >= DATE '{start_7.isoformat()}'
        """
    ).fetchone()[0]
    active_users_30d = con.execute(
        f"""
        SELECT count(DISTINCT CASE WHEN direction = 'in' THEN from_owner ELSE to_owner END)::BIGINT
        FROM _ext
        WHERE CAST(block_time AS DATE) >= DATE '{start_30.isoformat()}'
        """
    ).fetchone()[0]

    peak = max(daily, key=lambda r: r["volume_usd"])
    total_vol = float(total["inflow_usd"] or 0.0)
    active_days = max(1, int(total["active_days"] or 1))

    by_chain = _query(
        con,
        f"""
        SELECT
            chain,
            count(*)::BIGINT AS transfers,
            coalesce(sum(amount_usd) FILTER (WHERE direction = 'in'), 0) AS volume_usd,
            coalesce(sum(amount_usd) FILTER (WHERE direction = 'in' AND amount_usd <= {retail_cap_usd:.2f}), 0) AS retail_volume_usd,
            coalesce(sum(amount_usd) FILTER (WHERE direction = 'in'), 0) AS inflow_usd,
            coalesce(sum(amount_usd) FILTER (WHERE direction = 'out'), 0) AS outflow_usd,
            coalesce(sum(amount_usd), 0) AS gross_flow_usd
        FROM _ext
        GROUP BY chain
        ORDER BY volume_usd DESC
        """,
    )
    for r in by_chain:
        for k in ("volume_usd", "retail_volume_usd", "inflow_usd", "outflow_usd", "gross_flow_usd"):
            r[k] = _money(r[k])
        r["share_pct"] = _pct(r["volume_usd"], total_vol)

    by_token = _query(
        con,
        """
        SELECT
            token,
            count(*)::BIGINT AS transfers,
            coalesce(sum(amount_usd) FILTER (WHERE direction = 'in'), 0) AS volume_usd,
            coalesce(sum(amount_usd), 0) AS gross_flow_usd
        FROM _ext
        GROUP BY token
        ORDER BY volume_usd DESC
        """,
    )
    for r in by_token:
        r["volume_usd"] = _money(r["volume_usd"])
        r["gross_flow_usd"] = _money(r["gross_flow_usd"])
        r["share_pct"] = _pct(r["volume_usd"], total_vol)

    deposit_buckets = _query(
        con,
        """
        WITH binned AS (
            SELECT
                CASE
                    WHEN amount_usd < 50 THEN '<$50'
                    WHEN amount_usd < 250 THEN '$50-$250'
                    WHEN amount_usd < 1000 THEN '$250-$1K'
                    WHEN amount_usd < 5000 THEN '$1K-$5K'
                    WHEN amount_usd < 25000 THEN '$5K-$25K'
                    ELSE '$25K+'
                END AS bucket,
                CASE
                    WHEN amount_usd < 50 THEN 1
                    WHEN amount_usd < 250 THEN 2
                    WHEN amount_usd < 1000 THEN 3
                    WHEN amount_usd < 5000 THEN 4
                    WHEN amount_usd < 25000 THEN 5
                    ELSE 6
                END AS sort_order,
                amount_usd,
                lower(coalesce(from_owner, '')) AS cp
            FROM _ext
            WHERE direction = 'in' AND amount_usd > 0
        )
        SELECT
            bucket,
            count(*)::BIGINT AS transfers,
            coalesce(sum(amount_usd), 0) AS volume_usd,
            count(DISTINCT cp)::BIGINT AS wallets
        FROM binned
        GROUP BY bucket, sort_order
        ORDER BY sort_order
        """,
    )
    for b in deposit_buckets:
        b["volume_usd"] = _money(b["volume_usd"])
        b["share_pct"] = _pct(b["volume_usd"], total_vol)

    retention_row = _query(
        con,
        f"""
        WITH cp_stats AS (
            SELECT
                lower(coalesce(CASE WHEN direction = 'in' THEN from_owner ELSE to_owner END, '')) AS cp,
                count(*)::BIGINT AS tx_count,
                count(DISTINCT CAST(block_time AS DATE))::BIGINT AS active_days,
                max(CAST(block_time AS DATE)) AS last_day
            FROM _ext
            WHERE coalesce(CASE WHEN direction = 'in' THEN from_owner ELSE to_owner END, '') <> ''
            GROUP BY 1
        )
        SELECT
            count(*)::BIGINT AS total_wallets,
            count(*) FILTER (WHERE active_days >= 2 OR tx_count >= 2)::BIGINT AS returning_wallets,
            count(*) FILTER (WHERE active_days = 1 AND tx_count = 1)::BIGINT AS one_time_wallets,
            count(*) FILTER (WHERE last_day >= DATE '{start_30.isoformat()}' AND (active_days >= 2 OR tx_count >= 2))::BIGINT AS returning_wallets_30d
        FROM cp_stats
        """,
    )[0]
    ret_total = int(retention_row["total_wallets"] or 0)
    ret_returning = int(retention_row["returning_wallets"] or 0)
    retention = {
        "total_wallets": ret_total,
        "returning_wallets": ret_returning,
        "one_time_wallets": int(retention_row["one_time_wallets"] or 0),
        "returning_wallets_30d": int(retention_row["returning_wallets_30d"] or 0),
        "repeat_rate_pct": _pct(ret_returning, ret_total),
        "definition": "Returning wallets are distinct external addresses with 2+ transfers or activity on 2+ distinct days.",
    }

    deposit_frequency: list[dict] = []
    deposit_frequency_by_period: dict[str, list[dict]] = {}
    if show_deposit_frequency:
        deposit_frequency_by_period = {
            "all_time": _compute_deposit_frequency(con, last_day, None, frequency_tiers),
            "365d": _compute_deposit_frequency(con, last_day, last_day - timedelta(days=364), frequency_tiers),
            "90d": _compute_deposit_frequency(con, last_day, last_day - timedelta(days=89), frequency_tiers),
            "30d": _compute_deposit_frequency(con, last_day, last_day - timedelta(days=29), frequency_tiers),
        }
        deposit_frequency = deposit_frequency_by_period["all_time"]

    wallets = _query(
        con,
        f"""
        SELECT
            monitored_wallet AS wallet,
            count(*)::BIGINT AS transfers,
            count(*) FILTER (WHERE direction = 'in')::BIGINT AS transfers_in,
            count(*) FILTER (WHERE direction = 'out')::BIGINT AS transfers_out,
            coalesce(sum(amount_usd) FILTER (WHERE direction = 'in'), 0) AS volume_usd,
            coalesce(sum(amount_usd) FILTER (WHERE direction = 'in' AND amount_usd <= {retail_cap_usd:.2f}), 0) AS retail_volume_usd,
            coalesce(sum(amount_usd) FILTER (WHERE direction = 'in'), 0) AS inflow_usd,
            coalesce(sum(amount_usd) FILTER (WHERE direction = 'out'), 0) AS outflow_usd,
            coalesce(sum(amount_usd), 0) AS gross_flow_usd,
            list_sort(list_distinct(list(chain))) AS chains,
            count(DISTINCT CASE WHEN direction = 'in' THEN from_owner ELSE to_owner END)::BIGINT AS counterparties,
            min(block_time) AS first_block_time,
            max(block_time) AS last_block_time
        FROM _ext
        WHERE monitored_wallet IS NOT NULL
        GROUP BY monitored_wallet
        ORDER BY gross_flow_usd DESC
        LIMIT 100
        """,
    )
    wallet_txs_rows = _query(
        con,
        """
        WITH ranked AS (
            SELECT
                monitored_wallet AS wallet,
                tx_id,
                block_time,
                chain,
                direction,
                from_owner,
                to_owner,
                token,
                amount,
                amount_usd,
                ROW_NUMBER() OVER (PARTITION BY lower(monitored_wallet) ORDER BY block_time DESC) AS rn
            FROM _ext
            WHERE monitored_wallet IS NOT NULL
        )
        SELECT wallet, tx_id, block_time, chain, direction, from_owner, to_owner, token, amount, amount_usd
        FROM ranked
        WHERE rn <= 10
        ORDER BY block_time DESC
        """,
    )
    txs_by_wallet: dict[str, list[dict]] = defaultdict(list)
    for tx in wallet_txs_rows:
        wkey = (tx.pop("wallet") or "").lower()
        tx["amount"] = round(float(tx["amount"] or 0.0), 6)
        tx["amount_usd"] = _money(tx["amount_usd"])
        txs_by_wallet[wkey].append(tx)

    for idx, w in enumerate(wallets):
        in_u = _money(w["inflow_usd"])
        out_u = _money(w["outflow_usd"])
        w["volume_usd"] = _money(w["volume_usd"])
        w["retail_volume_usd"] = _money(w["retail_volume_usd"])
        w["inflow_usd"] = in_u
        w["outflow_usd"] = out_u
        w["net_flow_usd"] = _money(in_u - out_u)
        w["gross_flow_usd"] = _money(w["gross_flow_usd"])
        w["share_pct"] = _pct(w["volume_usd"], total_vol)
        if idx < 25:
            w["recent_txs"] = txs_by_wallet.get((w["wallet"] or "").lower(), [])

    recent_txs = _query(
        con,
        """
        SELECT
            tx_id,
            block_time,
            chain,
            monitored_wallet,
            direction,
            from_owner,
            to_owner,
            token,
            amount,
            amount_usd
        FROM _ext
        ORDER BY block_time DESC
        LIMIT 50
        """,
    )
    for tx in recent_txs:
        tx["amount"] = round(float(tx["amount"] or 0.0), 6)
        tx["amount_usd"] = _money(tx["amount_usd"])

    # --- Editorial Insights (#1 concentration, #2 heatmap, #3 new vs returning volume, #5 quarterly streak, #6 quarterly chain migration) ---
    top10_row = _query(
        con,
        """
        WITH cp_vol AS (
            SELECT
                lower(coalesce(from_owner, '')) AS cp,
                coalesce(sum(amount_usd), 0) AS vol
            FROM _ext
            WHERE direction = 'in' AND amount_usd > 0 AND coalesce(from_owner, '') <> ''
            GROUP BY 1
            ORDER BY vol DESC
            LIMIT 10
        )
        SELECT coalesce(sum(vol), 0) AS top10_usd FROM cp_vol
        """,
    )[0]
    concentration_top10_pct = _pct(float(top10_row["top10_usd"] or 0.0), total_vol)

    # #2 Activity heatmap: day_of_week (0=Sun..6=Sat) x hour (UTC)
    activity_heatmap = _query(
        con,
        """
        SELECT
            dayofweek(block_time)::INT AS dow,
            hour(block_time)::INT AS hour_utc,
            count(*)::BIGINT AS transfers,
            coalesce(sum(amount_usd) FILTER (WHERE direction = 'in'), 0) AS volume_usd
        FROM _ext
        GROUP BY 1, 2
        ORDER BY 1, 2
        """,
    )
    for h in activity_heatmap:
        h["volume_usd"] = _money(h["volume_usd"])

    # #3 Monthly New vs Returning volume split (inflows only)
    new_vs_returning_monthly = _query(
        con,
        """
        WITH first_seen AS (
            SELECT
                lower(coalesce(from_owner, '')) AS cp,
                DATE_TRUNC('month', min(block_time)) AS first_month
            FROM _ext
            WHERE direction = 'in' AND amount_usd > 0 AND coalesce(from_owner, '') <> ''
            GROUP BY 1
        )
        SELECT
            strftime(DATE_TRUNC('month', e.block_time), '%Y-%m') AS month,
            coalesce(sum(e.amount_usd) FILTER (WHERE DATE_TRUNC('month', e.block_time) = f.first_month), 0) AS new_volume_usd,
            coalesce(sum(e.amount_usd) FILTER (WHERE DATE_TRUNC('month', e.block_time) > f.first_month), 0) AS returning_volume_usd,
            count(DISTINCT lower(e.from_owner)) FILTER (WHERE DATE_TRUNC('month', e.block_time) = f.first_month)::BIGINT AS new_wallets,
            count(DISTINCT lower(e.from_owner)) FILTER (WHERE DATE_TRUNC('month', e.block_time) > f.first_month)::BIGINT AS returning_wallets
        FROM _ext e
        JOIN first_seen f ON lower(coalesce(e.from_owner, '')) = f.cp
        WHERE e.direction = 'in' AND e.amount_usd > 0 AND coalesce(e.from_owner, '') <> ''
        GROUP BY 1
        ORDER BY 1
        """,
    )
    for m in new_vs_returning_monthly:
        nv = _money(m["new_volume_usd"])
        rv = _money(m["returning_volume_usd"])
        m["new_volume_usd"] = nv
        m["returning_volume_usd"] = rv
        m["returning_share_pct"] = _pct(rv, nv + rv)

    # #5 Power-user streak: active in all 3 of the last 3 calendar months ending at last_day
    m0 = date(last_day.year, last_day.month, 1)
    m1 = (m0 - timedelta(days=1)).replace(day=1)
    m2 = (m1 - timedelta(days=1)).replace(day=1)
    streak_row = _query(
        con,
        f"""
        WITH m_cp AS (
            SELECT
                lower(coalesce(CASE WHEN direction = 'in' THEN from_owner ELSE to_owner END, '')) AS cp,
                count(DISTINCT DATE_TRUNC('month', block_time))::INT AS active_months
            FROM _ext
            WHERE CAST(block_time AS DATE) >= DATE '{m2.isoformat()}'
              AND CAST(block_time AS DATE) <= DATE '{last_day.isoformat()}'
              AND coalesce(CASE WHEN direction = 'in' THEN from_owner ELSE to_owner END, '') <> ''
            GROUP BY 1
        )
        SELECT
            count(*) FILTER (WHERE active_months >= 3)::BIGINT AS active_3_of_3_months,
            count(*) FILTER (WHERE active_months >= 2)::BIGINT AS active_2_of_3_months,
            count(*)::BIGINT AS active_any_3_months
        FROM m_cp
        """,
    )[0]

    # #6 Quarterly chain migration trend (share % by chain per quarter)
    chain_migration_quarterly = _query(
        con,
        """
        WITH q AS (
            SELECT
                strftime(DATE_TRUNC('quarter', block_time), '%Y') || '-Q' || quarter(block_time)::VARCHAR AS quarter,
                chain,
                coalesce(sum(amount_usd) FILTER (WHERE direction = 'in'), 0) AS volume_usd,
                count(*)::BIGINT AS transfers
            FROM _ext
            GROUP BY 1, 2
        ),
        qt AS (
            SELECT quarter, sum(volume_usd) AS q_total FROM q GROUP BY 1
        )
        SELECT q.quarter, q.chain, q.volume_usd, q.transfers,
               CASE WHEN qt.q_total > 0 THEN round((q.volume_usd / qt.q_total) * 100.0, 2) ELSE 0.0 END AS share_pct
        FROM q JOIN qt ON q.quarter = qt.quarter
        WHERE q.volume_usd > 0
        ORDER BY q.quarter, q.volume_usd DESC
        """,
    )
    for r in chain_migration_quarterly:
        r["volume_usd"] = _money(r["volume_usd"])

    # #7 Quarterly Cohort Retention Curve (active, new, returning wallets & repeat rate % per quarter)
    retention_quarterly = _query(
        con,
        """
        WITH first_q AS (
            SELECT
                lower(coalesce(CASE WHEN direction = 'in' THEN from_owner ELSE to_owner END, '')) AS cp,
                strftime(DATE_TRUNC('quarter', min(block_time)), '%Y') || '-Q' || quarter(min(block_time))::VARCHAR AS first_quarter
            FROM _ext
            WHERE coalesce(CASE WHEN direction = 'in' THEN from_owner ELSE to_owner END, '') <> ''
              AND amount_usd > 0.01
            GROUP BY 1
        ),
        q_wallets AS (
            SELECT
                strftime(DATE_TRUNC('quarter', e.block_time), '%Y') || '-Q' || quarter(e.block_time)::VARCHAR AS quarter,
                lower(coalesce(CASE WHEN e.direction = 'in' THEN e.from_owner ELSE e.to_owner END, '')) AS cp,
                count(*)::BIGINT AS txs,
                coalesce(sum(e.amount_usd) FILTER (WHERE e.direction = 'in'), 0) AS vol_in
            FROM _ext e
            WHERE coalesce(CASE WHEN e.direction = 'in' THEN e.from_owner ELSE e.to_owner END, '') <> ''
              AND e.amount_usd > 0.01
            GROUP BY 1, 2
        )
        SELECT
            qw.quarter,
            count(*)::BIGINT AS active_wallets,
            count(*) FILTER (WHERE qw.quarter = fq.first_quarter)::BIGINT AS new_wallets,
            count(*) FILTER (WHERE qw.quarter > fq.first_quarter)::BIGINT AS returning_wallets,
            count(*) FILTER (WHERE qw.txs >= 2)::BIGINT AS repeat_wallets_in_quarter,
            coalesce(sum(qw.vol_in) FILTER (WHERE qw.quarter = fq.first_quarter), 0) AS new_volume_usd,
            coalesce(sum(qw.vol_in) FILTER (WHERE qw.quarter > fq.first_quarter), 0) AS returning_volume_usd
        FROM q_wallets qw
        JOIN first_q fq ON qw.cp = fq.cp
        GROUP BY 1
        ORDER BY 1
        """,
    )
    for rq in retention_quarterly:
        aw = int(rq["active_wallets"] or 0)
        rw = int(rq["returning_wallets"] or 0)
        rq["repeat_rate_pct"] = _pct(rw, aw)
        rq["new_volume_usd"] = _money(rq["new_volume_usd"])
        rq["returning_volume_usd"] = _money(rq["returning_volume_usd"])

    insights = {
        "concentration_top10_pct": concentration_top10_pct,
        "activity_heatmap": activity_heatmap,
        "new_vs_returning_monthly": new_vs_returning_monthly,
        "streaks": {
            "window_months": [m2.strftime("%Y-%m"), m1.strftime("%Y-%m"), m0.strftime("%Y-%m")],
            "active_3_of_3_months": int(streak_row["active_3_of_3_months"] or 0),
            "active_2_of_3_months": int(streak_row["active_2_of_3_months"] or 0),
            "active_any_3_months": int(streak_row["active_any_3_months"] or 0),
        },
        "chain_migration_quarterly": chain_migration_quarterly,
        "retention_quarterly": retention_quarterly,
    }

    inflow = _money(total["inflow_usd"])
    outflow = _money(total["outflow_usd"])

    # Track external counterparty sets for anonymized cross-app overlap matrix
    cp_rows = _query(
        con,
        """
        SELECT DISTINCT lower(CASE WHEN direction = 'in' THEN from_owner ELSE to_owner END) AS cp
        FROM _ext
        WHERE coalesce(CASE WHEN direction = 'in' THEN from_owner ELSE to_owner END, '') <> ''
          AND amount_usd > 0.01
        """,
    )
    counterparty_set = {r["cp"] for r in cp_rows if r.get("cp")}

    # Pure-onchain round-trip / refund / self-fill detection (same wallet + same token returning from contract)
    rt_rows = _query(
        con,
        """
        WITH in_w AS (
            SELECT lower(from_owner) AS wallet, upper(token) AS token, count(*)::BIGINT AS in_txs, coalesce(sum(amount_usd), 0) AS in_usd
            FROM _ext
            WHERE direction = 'in' AND coalesce(from_owner, '') <> '' AND amount_usd > 0.01
            GROUP BY 1, 2
        ),
        out_w AS (
            SELECT lower(to_owner) AS wallet, upper(token) AS token, count(*)::BIGINT AS out_txs, coalesce(sum(amount_usd), 0) AS out_usd
            FROM _ext
            WHERE direction = 'out' AND coalesce(to_owner, '') <> '' AND amount_usd > 0.01
            GROUP BY 1, 2
        )
        SELECT
            count(DISTINCT i.wallet)::BIGINT AS round_trip_wallets,
            coalesce(sum(least(i.in_usd, o.out_usd)), 0) AS round_trip_usd,
            coalesce(sum(least(i.in_txs, o.out_txs)), 0)::BIGINT AS round_trip_txs
        FROM in_w i
        JOIN out_w o ON i.wallet = o.wallet AND i.token = o.token
        """,
    )
    rt = rt_rows[0] if rt_rows else {}
    rt_usd = _money(min(float(rt.get("round_trip_usd") or 0.0), inflow))
    rt_wallets = int(rt.get("round_trip_wallets") or 0)
    rt_txs = int(rt.get("round_trip_txs") or 0)
    tx_out_total = int(total["transfers_out"] or 0)
    settlement_stats = {
        "placed_usd": inflow,
        "round_trip_usd": rt_usd if tx_out_total > 0 else 0.0,
        "round_trip_share_pct": _pct(rt_usd, inflow) if tx_out_total > 0 else 0.0,
        "round_trip_wallets": rt_wallets if tx_out_total > 0 else 0,
        "round_trip_txs": rt_txs if tx_out_total > 0 else 0,
        "net_settled_usd": _money(max(0.0, inflow - rt_usd)) if tx_out_total > 0 else inflow,
        "method": "fee_derived_one_leg_swap" if tx_out_total == 0 else "onchain_same_wallet_token_round_trip",
        "note": (
            "1x settled swap volume derived from official fee inflows; zero outbound refund leg."
            if tx_out_total == 0
            else "Heuristic estimate subtracting same-wallet, same-token round-trips returned from monitored contracts (not full contract-event refund decoding)."
        ),
    }

    return {
        "totals": {
            "transfers": total["transfers"],
            "transfers_in": total["transfers_in"],
            "transfers_out": total["transfers_out"],
            "volume_usd": inflow,
            "retail_volume_usd": _money(total["retail_volume_usd"]),
            "retail_transfers": total["retail_transfers"],
            "retail_cap_usd": _money(retail_cap_usd),
            "inflow_usd": inflow,
            "outflow_usd": outflow,
            "net_flow_usd": _money(inflow - outflow),
            "gross_flow_usd": _money(total["gross_flow_usd"]),
            "avg_tx_usd": _money(total["avg_tx_usd"]),
            "median_tx_usd": _money(total["median_tx_usd"]),
            "max_tx_usd": _money(total["max_tx_usd"]),
            "internal_transfers": internal["internal_transfers"],
            "internal_volume_usd": _money(internal["internal_volume_usd"]),
            "monitored_wallets": total["monitored_wallets"],
            "counterparties": total["counterparties"],
            "tokens_count": total["tokens_count"],
            "chains_count": total["chains_count"],
            "active_days": total["active_days"],
            "txs_per_day": round(total["transfers"] / active_days, 2),
            "avg_daily_volume_usd": _money(total_vol / active_days),
            "peak_day": {"date": peak["date"], "volume_usd": peak["volume_usd"]},
            "volume_7d_usd": _money(vol_7),
            "volume_7d_growth_pct": _growth_pct(vol_7, vol_prev_7),
            "transfers_7d": tx_7,
            "active_users_7d": int(active_users_7d or 0),
            "volume_30d_usd": _money(vol_30),
            "volume_30d_growth_pct": _growth_pct(vol_30, vol_prev_30),
            "transfers_30d": tx_30,
            "active_users_30d": int(active_users_30d or 0),
            "active_wallets_definition": "Distinct external counterparty addresses interacting with monitored product wallets (excludes internal transfers and dust <= 0.01).",
            "first_block_time": total["first_block_time"],
            "last_block_time": total["last_block_time"],
            "last_ingested_at": total["last_ingested_at"],
        },
        "chains": by_chain,
        "tokens": by_token,
        "deposit_buckets": deposit_buckets,
        "deposit_frequency": deposit_frequency,
        "deposit_frequency_by_period": deposit_frequency_by_period,
        "retention": retention,
        "wallets": wallets,
        "recent_txs": recent_txs,
        "insights": insights,
        "settlement_stats": settlement_stats,
        "monthly": monthly,
        "daily": daily,
        "_counterparty_set": counterparty_set,
    }


CATEGORY_LABELS = {
    "exchange": "Exchanges",
    "fx_rail": "FX Rails",
    "b2b_fx": "B2B FX",
    "offramp_infra": "Off-ramp Infrastructure",
    "exchange_ramp": "On/Off-ramps",
    "cards_travel": "Cards & Travel",
    "markets": "Prediction Markets",
    "payments": "Payments",
    "payroll": "Payroll",
    "other": "Other",
}


def _build_segmentation(pid: str, total: dict, retail_cap_usd: float, by_chain: list[dict], by_token: list[dict], methodology: dict) -> dict:
    inflow_u = _money(total["inflow_usd"])
    outflow_u = _money(total["outflow_usd"])
    gross_u = _money(total["gross_flow_usd"])
    net_u = _money(inflow_u - outflow_u)
    retail_u = _money(total["retail_volume_usd"])
    inst_u = _money(max(0.0, inflow_u - retail_u))
    tx_in = int(total["transfers_in"] or 0)
    tx_out = int(total["transfers_out"] or 0)
    tx_ret = int(total["retail_transfers"] or 0)
    tx_inst = max(0, tx_in - tx_ret)

    flow_scope = methodology.get("flow_scope", "inflow_only")
    lifecycle_status = methodology.get("lifecycle_status", "transfer_level")
    lifecycle_note = methodology.get("lifecycle_note")
    if not lifecycle_note:
        if flow_scope == "one_leg_swap":
            lifecycle_status = "fee_derived_one_leg_swap"
            lifecycle_note = "Derived 1x swap volume segmented by chain, token, and ticket size."
        elif flow_scope == "inflow_and_outflow":
            lifecycle_status = "deposit_and_withdrawal_split"
            lifecycle_note = "Deposits (inflow) and withdrawals (outflow) tracked separately; never sum gross."
        else:
            lifecycle_note = "Gross onchain inflow vs outflow and retail vs institutional segmentation."

    return {
        "lifecycle_status": lifecycle_status,
        "lifecycle_note": lifecycle_note,
        "flow_split": {
            "inflow_usd": inflow_u,
            "outflow_usd": outflow_u,
            "net_flow_usd": net_u,
            "gross_flow_usd": gross_u,
            "transfers_in": tx_in,
            "transfers_out": tx_out,
            "outflow_to_inflow_ratio": round(outflow_u / inflow_u, 4) if inflow_u > 0 else None,
        },
        "tier_split": {
            "retail_cap_usd": retail_cap_usd,
            "retail_usd": retail_u,
            "retail_transfers": tx_ret,
            "retail_share_pct": _pct(retail_u, inflow_u),
            "institutional_usd": inst_u,
            "institutional_transfers": tx_inst,
            "institutional_share_pct": _pct(inst_u, inflow_u),
        },
        "chain_split": [
            {"chain": c["chain"], "volume_usd": c["volume_usd"], "share_pct": c["share_pct"]}
            for c in by_chain
        ],
        "token_split": [
            {"token": tok["token"], "volume_usd": tok["volume_usd"], "share_pct": tok["share_pct"]}
            for tok in by_token[:8]
        ],
    }


def _upload_json(s3, bucket: str, key: str, payload: dict, is_public: bool) -> None:
    cache_ctrl = "public, max-age=300, s-maxage=300" if is_public else "private, no-store"
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(payload, separators=(",", ":")).encode("utf-8"),
        ContentType="application/json; charset=utf-8",
        CacheControl=cache_ctrl,
    )


def _delete_stale_public(s3, bucket: str, pid: str, mask_logs: bool = False) -> None:
    key = f"public/products/{pid}.json"
    try:
        s3.head_object(Bucket=bucket, Key=key)
    except ClientError:
        return
    s3.delete_object(Bucket=bucket, Key=key)
    if mask_logs:
        log.warning("Removed stale public snapshot for a private source")
    else:
        log.warning("Removed stale public snapshot for private project: %s", key)


def build_snapshots(skip_sync: bool = False, upload: bool = True, sync_config: bool = False) -> None:
    env = load_env(ROOT / ".env")
    bucket = get_bucket(env)
    mask_logs = env.get("CI", "").lower() == "true"
    s3 = make_s3(env) if (not skip_sync or upload or sync_config) else None

    if sync_config and s3:
        n_cfg = sync_config_from_r2(s3, bucket, ROOT / "config")
        log.info("Synced %d config files from R2", n_cfg)

    projects_cfg = json.loads((ROOT / "config" / "projects.json").read_text(encoding="utf-8"))
    meta_map = _project_meta(projects_cfg)

    if skip_sync:
        parquet_files = sorted(CACHE.rglob("*.parquet"))
    else:
        parquet_files = sync_curated_cache(s3, bucket)

    by_project: dict[str, list[str]] = defaultdict(list)
    for p in parquet_files:
        rel = p.relative_to(CACHE).parts
        if "transfers" not in rel:
            continue
        if len(rel) >= 4 and rel[0] == "curated" and rel[1] in ("evm", "solana", "tron"):
            by_project[rel[2]].append(p.as_posix())
        elif len(rel) >= 3 and rel[0] == "curated":
            by_project[rel[1]].append(p.as_posix())

    con = duckdb.connect()
    fx_table, fx_fallbacks = _load_fx_table(s3, bucket)
    _register_fx_tables(con, fx_table, fx_fallbacks)
    log.info("Loaded daily FX rates for %d currencies (%s)", len(fx_table), ", ".join(sorted(fx_table)))
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    public_summaries = []
    private_count = 0
    public_cp_sets: dict[str, set[str]] = {}
    revenue_rows: list[dict] = []

    (OUT / "public" / "products").mkdir(parents=True, exist_ok=True)
    (OUT / "private" / "products").mkdir(parents=True, exist_ok=True)

    for pid, files in sorted(by_project.items()):
        pmeta = meta_map.get(pid, {"name": pid.title(), "visibility": "public", "category": "other", "chains": set(), "exclude_counterparties": set(), "retail_cap_usd": 5000.0})
        data = _analyze_product(
            con,
            files,
            allowed_chains=pmeta.get("chains") or None,
            exclude_counterparties=pmeta.get("exclude_counterparties") or None,
            exclude_tokens=pmeta.get("exclude_tokens") or None,
            retail_cap_usd=pmeta.get("retail_cap_usd", 5000.0),
            historical_chain_scale=pmeta.get("historical_chain_scale") or None,
            historical_scale_before=pmeta.get("historical_scale_before") or None,
            show_deposit_frequency=pmeta.get("show_deposit_frequency", True),
            frequency_tiers=pmeta.get("frequency_tiers", "standard"),
        )
        if not data:
            log.info("[%s] skipped (no external transfers > 0)", pid)
            continue
        cp_set = data.pop("_counterparty_set", set())
        visibility = pmeta["visibility"]
        is_pub = visibility == "public"

        # Compute documented fee/revenue estimate (only when fee_bps is configured!)
        fee_bps_cfg = None
        net_bps_cfg = None
        for _, scfg in projects_cfg.items():
            if scfg.get("project_id") == pid:
                if scfg.get("fee_bps") is not None:
                    fee_bps_cfg = float(scfg["fee_bps"])
                if scfg.get("network_fee_bps"):
                    net_bps_cfg = {k: float(v) for k, v in scfg["network_fee_bps"].items()}
        est_fee_usd = None
        fee_basis = "not_disclosed"
        if net_bps_cfg:
            est_fee_usd = _money(
                sum(c["volume_usd"] * (net_bps_cfg.get(c["chain"], fee_bps_cfg or 0.0) / 10000.0) for c in data["chains"])
            )
            fee_basis = "documented_network_fee_bps"
        elif fee_bps_cfg is not None:
            est_fee_usd = _money(data["totals"]["volume_usd"] * (fee_bps_cfg / 10000.0))
            fee_basis = "documented_fee_bps"

        if is_pub:
            public_cp_sets[pid] = cp_set
            revenue_rows.append(
                {
                    "id": pid,
                    "name": pmeta["name"],
                    "category": pmeta["category"],
                    "volume_usd": data["totals"]["volume_usd"],
                    "estimated_fee_usd": est_fee_usd,
                    "effective_bps": round((est_fee_usd / data["totals"]["volume_usd"]) * 10000.0, 2) if (est_fee_usd is not None and data["totals"]["volume_usd"] > 0) else None,
                    "fee_basis": fee_basis,
                }
            )

        payload = {
            "id": pid,
            "name": pmeta["name"],
            "category": pmeta["category"],
            "category_label": CATEGORY_LABELS.get(pmeta["category"], pmeta["category"].replace("_", " ").title()),
            "visibility": visibility,
            "updated_at": now_iso,
            "methodology": pmeta.get("methodology") or {},
            "segmentation": _build_segmentation(
                pid=pid,
                total=data["totals"],
                retail_cap_usd=pmeta.get("retail_cap_usd", 5000.0),
                by_chain=data["chains"],
                by_token=data["tokens"],
                methodology=pmeta.get("methodology") or {},
            ),
            **data,
        }
        out_path = OUT / visibility / "products" / f"{pid}.json"
        out_path.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")

        if upload and s3:
            _upload_json(s3, bucket, f"{visibility}/products/{pid}.json", payload, is_public=is_pub)
            if not is_pub:
                _delete_stale_public(s3, bucket, pid, mask_logs=mask_logs)

        if is_pub:
            public_summaries.append(
                {
                    "id": pid,
                    "name": payload["name"],
                    "category": pmeta["category"],
                    "category_label": CATEGORY_LABELS.get(pmeta["category"], pmeta["category"].replace("_", " ").title()),
                    "volume_usd": data["totals"]["volume_usd"],
                    "retail_volume_usd": data["totals"]["retail_volume_usd"],
                    "volume_7d_usd": data["totals"]["volume_7d_usd"],
                    "volume_30d_usd": data["totals"]["volume_30d_usd"],
                    "volume_30d_growth_pct": data["totals"]["volume_30d_growth_pct"],
                    "transfers": data["totals"]["transfers"],
                    "avg_tx_usd": data["totals"]["avg_tx_usd"],
                    "chains_count": data["totals"]["chains_count"],
                    "last_block_time": data["totals"]["last_block_time"],
                    "headline_metric": (pmeta.get("methodology") or {}).get("headline_metric", "inflow_usd"),
                    "flow_scope": (pmeta.get("methodology") or {}).get("flow_scope", "inflow_only"),
                }
            )
        else:
            private_count += 1
        label = f"source-{len(public_summaries) + private_count}" if mask_logs else pid
        log.info(
            "[%s] %-14s $%14s | %8d txs | %d chains",
            visibility.upper().ljust(7),
            label,
            f"{data['totals']['volume_usd']:,.2f}",
            data["totals"]["transfers"],
            data["totals"]["chains_count"],
        )

    public_summaries.sort(key=lambda x: -x["volume_usd"])
    total_all_vol = sum(p["volume_usd"] for p in public_summaries)

    cat_map: dict[str, dict] = {}
    for p in public_summaries:
        ck = p["category"]
        if ck not in cat_map:
            cat_map[ck] = {
                "category": ck,
                "label": CATEGORY_LABELS.get(ck, ck.replace("_", " ").title()),
                "products_count": 0,
                "volume_usd": 0.0,
                "retail_volume_usd": 0.0,
                "volume_7d_usd": 0.0,
                "volume_30d_usd": 0.0,
                "transfers": 0,
                "products": [],
            }
        g = cat_map[ck]
        g["products_count"] += 1
        g["volume_usd"] += p["volume_usd"]
        g["retail_volume_usd"] += p["retail_volume_usd"]
        g["volume_7d_usd"] += p["volume_7d_usd"]
        g["volume_30d_usd"] += p["volume_30d_usd"]
        g["transfers"] += p["transfers"]
        g["products"].append(p["id"])

    categories = []
    for g in cat_map.values():
        g["volume_usd"] = _money(g["volume_usd"])
        g["retail_volume_usd"] = _money(g["retail_volume_usd"])
        g["volume_7d_usd"] = _money(g["volume_7d_usd"])
        g["volume_30d_usd"] = _money(g["volume_30d_usd"])
        g["share_of_total_pct"] = _pct(g["volume_usd"], total_all_vol)
        categories.append(g)
    categories.sort(key=lambda x: -x["volume_usd"])

    categories_payload = {
        "updated_at": now_iso,
        "categories_count": len(categories),
        "total_volume_usd": _money(total_all_vol),
        "categories": categories,
    }
    (OUT / "public" / "categories.json").write_text(
        json.dumps(categories_payload, separators=(",", ":")), encoding="utf-8"
    )
    if upload and s3:
        _upload_json(s3, bucket, "public/categories.json", categories_payload, is_public=True)

    overview = {
        "updated_at": now_iso,
        "products_count": len(public_summaries),
        "categories_count": len(categories),
        "total_volume_usd": _money(total_all_vol),
        "total_retail_volume_usd": _money(sum(p["retail_volume_usd"] for p in public_summaries)),
        "total_volume_7d_usd": _money(sum(p["volume_7d_usd"] for p in public_summaries)),
        "total_volume_30d_usd": _money(sum(p["volume_30d_usd"] for p in public_summaries)),
        "categories": categories,
        "products": public_summaries,
    }
    (OUT / "public" / "overview.json").write_text(
        json.dumps(overview, separators=(",", ":")), encoding="utf-8"
    )
    if upload and s3:
        _upload_json(s3, bucket, "public/overview.json", overview, is_public=True)

    # Anonymized Cross-App Wallet Overlap Matrix (counts & percentages only; zero addresses!)
    pub_ids = sorted(public_cp_sets.keys())
    overlap_pairs = []
    wallet_summary = []
    all_seen_once: dict[str, int] = defaultdict(int)
    for pid, s in public_cp_sets.items():
        for cp in s:
            all_seen_once[cp] += 1

    for pid in pub_ids:
        s = public_cp_sets[pid]
        multi = sum(1 for cp in s if all_seen_once[cp] >= 2)
        wallet_summary.append(
            {
                "id": pid,
                "unique_wallets": len(s),
                "multi_app_wallets": multi,
                "multi_app_rate_pct": _pct(multi, len(s)),
            }
        )
    for i in range(len(pub_ids)):
        for j in range(i + 1, len(pub_ids)):
            a, b = pub_ids[i], pub_ids[j]
            sa, sb = public_cp_sets[a], public_cp_sets[b]
            shared = len(sa & sb)
            if shared == 0:
                continue
            overlap_pairs.append(
                {
                    "venue_a": a,
                    "venue_b": b,
                    "shared_wallets": shared,
                    "pct_of_a": _pct(shared, len(sa)),
                    "pct_of_b": _pct(shared, len(sb)),
                }
            )
    overlap_pairs.sort(key=lambda x: -x["shared_wallets"])
    overlap_payload = {
        "updated_at": now_iso,
        "venues_count": len(pub_ids),
        "unique_wallets_across_venues": len(all_seen_once),
        "multi_app_wallets_total": sum(1 for c in all_seen_once.values() if c >= 2),
        "note": "Anonymized aggregate overlap across public venues (dust <= $0.01 excluded). No individual wallet addresses exposed.",
        "venues": sorted(wallet_summary, key=lambda x: -x["unique_wallets"]),
        "pairs": overlap_pairs,
    }
    (OUT / "public" / "overlap.json").write_text(
        json.dumps(overlap_payload, separators=(",", ":")), encoding="utf-8"
    )
    if upload and s3:
        _upload_json(s3, bucket, "public/overlap.json", overlap_payload, is_public=True)

    # Documented Protocol Revenue / Fee Estimates
    revenue_rows.sort(key=lambda x: -(x["estimated_fee_usd"] if x["estimated_fee_usd"] is not None else -1.0))
    revenue_payload = {
        "updated_at": now_iso,
        "total_estimated_fee_usd": _money(sum(r["estimated_fee_usd"] for r in revenue_rows if r["estimated_fee_usd"] is not None)),
        "note": "Estimated fees are computed strictly for venues with documented fee_bps in configuration; others are marked not_disclosed.",
        "venues": revenue_rows,
    }
    (OUT / "public" / "revenue.json").write_text(
        json.dumps(revenue_payload, separators=(",", ":")), encoding="utf-8"
    )
    if upload and s3:
        _upload_json(s3, bucket, "public/revenue.json", revenue_payload, is_public=True)

    log.info("Done: %d public (%d categories, %d overlap pairs), %d private snapshots.", len(public_summaries), len(categories), len(overlap_pairs), private_count)
