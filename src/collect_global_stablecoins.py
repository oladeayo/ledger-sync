"""Standalone global non-USD local-stablecoin collector.

Reuses the existing regional (Africa) circulating snapshot from R2 with zero
duplicate RPC calls, collects active non-African deployments from private R2
config/global_stablecoins.json, and publishes an institutional dataset with:
  - supply & market cap by region, country, currency, token, chain, deployment
  - live FX rates for all pegged local currencies
  - regional dominance shares & cross-region comparison ratios
  - Herfindahl-Hirschman Index (HHI) concentration per region
  - supply_basis tagging ('circulating' vs 'raw_total_supply')
  - daily historical snapshots + rolling 7d / 30d / 1y deltas

Publishes to:
  public/global-stablecoins/overview.json
"""

from __future__ import annotations

import json
import logging
import os
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timezone
from pathlib import Path

import requests

from .r2 import get_bucket, load_env, load_state, make_s3, save_state, sync_config_from_r2

log = logging.getLogger("ledger-sync.global-stablecoins")
ROOT = Path(__file__).resolve().parent.parent

EVM_HOSTS = {
    "ethereum":    "https://eth-mainnet.g.alchemy.com/v2/{key}",
    "polygon":     "https://polygon-mainnet.g.alchemy.com/v2/{key}",
    "bnb":         "https://bnb-mainnet.g.alchemy.com/v2/{key}",
    "base":        "https://base-mainnet.g.alchemy.com/v2/{key}",
    "arbitrum":    "https://arb-mainnet.g.alchemy.com/v2/{key}",
    "optimism":    "https://opt-mainnet.g.alchemy.com/v2/{key}",
    "avalanche_c": "https://avax-mainnet.g.alchemy.com/v2/{key}",
    "avalanche":   "https://avax-mainnet.g.alchemy.com/v2/{key}",
    "celo":        "https://celo-mainnet.g.alchemy.com/v2/{key}",
    "worldchain":  "https://worldchain-mainnet.g.alchemy.com/v2/{key}",
}
PUBLIC_RPCS = {
    "gnosis":     "https://rpc.gnosischain.com",
    "linea":      "https://rpc.linea.build",
    "kaia":       "https://public-en.node.kaia.io",
    "celo":       "https://forno.celo.org",
    "arc":        "https://rpc.mainnet.arc.io",
    "worldchain": "https://worldchain-mainnet.g.alchemy.com/public",
    "ink":        "https://rpc-gel.inkonchain.com",
    "tempo":      "https://rpc.tempo.xyz",
}
FALLBACK_RPCS = {
    "gnosis": "https://gnosis-rpc.publicnode.com",
    "linea":  "https://linea-rpc.publicnode.com",
    "kaia":   "https://klaytn.drpc.org",
    "ink":    "https://rpc-qnd.inkonchain.com",
}
SOLANA_PUBLIC = "https://api.mainnet-beta.solana.com"


def _rpc(url: str, method: str, params: list, retries: int = 3):
    payload = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    headers = {"Content-Type": "application/json", "User-Agent": "ledger-sync/1.0"}
    for attempt in range(retries):
        try:
            r = requests.post(url, json=payload, headers=headers, timeout=18)
            if r.status_code == 429 and attempt < retries - 1:
                time.sleep(1.2 * (attempt + 1))
                continue
            r.raise_for_status()
            data = r.json()
            if "error" in data:
                return None
            return data.get("result")
        except Exception:
            if attempt == retries - 1:
                return None
            time.sleep(0.8)
    return None


def _evm_urls(chain: str, api_key: str) -> list[str]:
    urls: list[str] = []
    if chain in EVM_HOSTS and api_key:
        urls.append(EVM_HOSTS[chain].format(key=api_key))
    if chain in PUBLIC_RPCS:
        urls.append(PUBLIC_RPCS[chain])
    if chain in FALLBACK_RPCS:
        urls.append(FALLBACK_RPCS[chain])
    return urls


def _load_fx_rates(s3, bucket: str) -> dict[str, float]:
    rates: dict[str, float] = {}
    try:
        obj = s3.get_object(Bucket=bucket, Key="state/fx_prices.json")
        parsed = json.loads(obj["Body"].read().decode("utf-8"))
        for sym, days in parsed.items():
            if isinstance(days, dict) and days:
                rates[sym.upper()] = float(days[max(days)])
    except Exception:
        pass
    try:
        r = requests.get("https://open.er-api.com/v6/latest/USD", timeout=12)
        if r.status_code == 200:
            live = r.json().get("rates") or {}
            for sym, per_usd in live.items():
                if per_usd and float(per_usd) > 0:
                    rates[sym.upper()] = 1.0 / float(per_usd)
    except Exception:
        pass
    return rates


def _fetch_one(tok: dict, api_key: str, fx: dict[str, float]) -> dict | None:
    chain = tok["chain"].lower()
    addr = tok["address"]
    dec = int(tok.get("decimals", 18))
    currency = tok["currency"].upper()
    name = tok["token_name"]
    country = tok.get("country", "")
    region = tok.get("region", "Other")
    excl = tok.get("exclude_holders") or []

    total_sup: float | None = None
    excl_amt = 0.0

    if chain == "solana":
        sol_urls = [f"https://solana-mainnet.g.alchemy.com/v2/{api_key}"] if api_key else []
        sol_urls.append(SOLANA_PUBLIC)
        for u in sol_urls:
            res = _rpc(u, "getTokenSupply", [addr])
            if isinstance(res, dict) and isinstance(res.get("value"), dict):
                ui = res["value"].get("uiAmount")
                if ui is not None:
                    total_sup = float(ui)
                    break
    else:
        urls = _evm_urls(chain, api_key)
        for u in urls:
            res = _rpc(u, "eth_call", [{"to": addr, "data": "0x18160ddd"}, "latest"])
            if isinstance(res, str) and res.startswith("0x") and len(res) > 2:
                try:
                    total_sup = int(res, 16) / (10 ** dec)
                except Exception:
                    total_sup = None
                if total_sup is not None:
                    for ea in excl:
                        bdata = "0x70a08231" + ea.lower().replace("0x", "").zfill(64)
                        bres = _rpc(u, "eth_call", [{"to": addr, "data": bdata}, "latest"])
                        if isinstance(bres, str) and bres.startswith("0x") and len(bres) > 2:
                            try:
                                excl_amt += int(bres, 16) / (10 ** dec)
                            except Exception:
                                pass
                    break

    if total_sup is None or total_sup <= 0:
        return None

    circ_sup = max(0.0, total_sup - excl_amt)
    usd_rate = fx.get(currency, 0.0)
    mcap_usd = round(circ_sup * usd_rate, 2) if usd_rate > 0 else 0.0
    total_usd = round(total_sup * usd_rate, 2) if usd_rate > 0 else 0.0
    basis = "circulating" if excl else "raw_total_supply"

    return {
        "token_name": name,
        "region": region,
        "country": country,
        "currency": currency,
        "chain": chain,
        "address": addr,
        "decimals": dec,
        "supply_basis": basis,
        "total_supply_local": round(total_sup, 2),
        "total_supply_usd": total_usd,
        "circulating_supply_local": round(circ_sup, 2),
        "market_cap_usd": mcap_usd,
        "excluded_treasury_local": round(excl_amt, 2),
        "fx_local_per_usd": round(1.0 / usd_rate, 4) if usd_rate > 0 else None,
        "note": tok.get("note", ""),
    }


def _load_africa_deployments(s3, bucket: str) -> list[dict]:
    """Reuse audited circulating deployments directly from R2 regional overview."""
    try:
        obj = s3.get_object(Bucket=bucket, Key="public/stablecoins/overview.json")
        ov = json.loads(obj["Body"].read().decode("utf-8"))
    except Exception as exc:
        log.warning("Could not load regional overview from R2: %s", type(exc).__name__)
        return []

    out: list[dict] = []
    for d in ov.get("deployments") or []:
        mcap = float(d.get("market_cap_usd") or 0.0)
        if mcap <= 0:
            continue
        out.append({
            "token_name": d.get("token_name", ""),
            "region": "Africa",
            "country": d.get("country", ""),
            "currency": str(d.get("currency", "")).upper(),
            "chain": str(d.get("chain", "")).lower(),
            "address": d.get("address", ""),
            "decimals": d.get("decimals"),
            "supply_basis": "circulating",
            "total_supply_local": round(float(d.get("total_supply_local") or 0.0), 2),
            "total_supply_usd": round(float(d.get("total_supply_usd") or mcap), 2),
            "circulating_supply_local": round(float(d.get("circulating_supply_local") or 0.0), 2),
            "market_cap_usd": round(mcap, 2),
            "excluded_treasury_local": round(float(d.get("excluded_treasury_local") or 0.0), 2),
            "fx_local_per_usd": d.get("fx_local_per_usd"),
            "note": d.get("note", ""),
        })
    return out


def _compute_hhi(shares_pct: list[float]) -> float:
    """Herfindahl-Hirschman Index (0..10000); higher = more concentrated."""
    return round(sum(s * s for s in shares_pct), 1)


def _compute_delta(hist_rows: list[dict], today: date, days_back: int, cur_val: float) -> dict:
    if not hist_rows:
        return {"days": days_back, "baseline_date": None, "baseline_usd": None, "change_usd": None, "change_pct": None}
    target = today.toordinal() - days_back
    best = None
    best_dist = 999999
    for r in hist_rows:
        rd = r.get("date")
        if not rd:
            continue
        try:
            ord_d = date.fromisoformat(rd).toordinal()
        except Exception:
            continue
        if ord_d >= today.toordinal():
            continue
        dist = abs(ord_d - target)
        if dist < best_dist and dist <= max(7, int(days_back * 0.25)):
            best_dist = dist
            best = r
    if not best:
        return {"days": days_back, "baseline_date": None, "baseline_usd": None, "change_usd": None, "change_pct": None}
    bval = float(best.get("total_market_cap_usd") or 0.0)
    chg = round(cur_val - bval, 2)
    pct = round(((cur_val - bval) / bval) * 100.0, 2) if bval > 0 else None
    return {"days": days_back, "baseline_date": best["date"], "baseline_usd": round(bval, 2), "change_usd": chg, "change_pct": pct}


def collect_global_stablecoins(sync_config: bool = False, upload: bool = True) -> dict:
    env = load_env(ROOT / ".env")
    bucket = get_bucket(env)
    api_key = os.environ.get("ALCHEMY_API_KEY") or env.get("ALCHEMY_API_KEY", "")
    s3 = make_s3(env)

    if sync_config:
        n = sync_config_from_r2(s3, bucket, ROOT / "config")
        log.info("Synced %d config files from R2", n)

    cfg_path = ROOT / "config" / "global_stablecoins.json"
    if not cfg_path.exists():
        log.warning("No config/global_stablecoins.json found; skipping global stablecoins collection.")
        return {}

    global_tokens = json.loads(cfg_path.read_text(encoding="utf-8"))
    fx = _load_fx_rates(s3, bucket)
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    today_str = now_iso[:10]
    today_date = date.fromisoformat(today_str)

    # 1. Reuse audited Africa deployments from R2 (0 duplicate RPC calls)
    deployments = _load_africa_deployments(s3, bucket)
    log.info("Loaded %d audited regional (Africa) deployments from R2", len(deployments))

    # 2. Fetch non-African deployments in parallel
    fetched: list[dict] = []
    with ThreadPoolExecutor(max_workers=8) as pool:
        futs = [pool.submit(_fetch_one, tok, api_key, fx) for tok in global_tokens]
        for f in as_completed(futs):
            res = f.result()
            if res:
                fetched.append(res)
    log.info("Fetched %d / %d active non-African deployments", len(fetched), len(global_tokens))
    deployments.extend(fetched)

    # 3. Aggregate across Region, Country, Currency, Token, Chain
    by_region_raw: dict[str, dict] = defaultdict(lambda: {
        "market_cap_usd": 0.0, "deployments_count": 0,
        "tokens": defaultdict(float), "currencies": set(), "countries": set(), "chains": set(),
        "circulating_count": 0, "raw_supply_count": 0,
    })
    by_country_raw: dict[str, dict] = defaultdict(lambda: {
        "region": "", "market_cap_usd": 0.0, "deployments_count": 0, "currencies": set(), "tokens": set(),
    })
    by_currency_raw: dict[str, dict] = defaultdict(lambda: {
        "market_cap_usd": 0.0, "market_cap_local": 0.0, "deployments_count": 0, "regions": set(), "tokens": set(),
    })
    by_token_raw: dict[str, dict] = defaultdict(lambda: {
        "region": "", "country": "", "currency": "", "supply_basis": "raw_total_supply",
        "market_cap_usd": 0.0, "circulating_supply_local": 0.0, "chains": [], "deployments_count": 0,
    })
    by_chain_raw: dict[str, dict] = defaultdict(lambda: {
        "market_cap_usd": 0.0, "deployments_count": 0, "regions": set(),
    })

    for d in deployments:
        m = float(d["market_cap_usd"] or 0.0)
        reg = d["region"]
        cnt = d["country"]
        cur = d["currency"]
        tn = d["token_name"]
        ch = d["chain"]

        rr = by_region_raw[reg]
        rr["market_cap_usd"] += m
        rr["deployments_count"] += 1
        rr["tokens"][tn] += m
        if cur:
            rr["currencies"].add(cur)
        if cnt:
            rr["countries"].add(cnt)
        if ch:
            rr["chains"].add(ch)
        if d["supply_basis"] == "circulating":
            rr["circulating_count"] += 1
        else:
            rr["raw_supply_count"] += 1

        cc = by_country_raw[cnt]
        cc["region"] = reg
        cc["market_cap_usd"] += m
        cc["deployments_count"] += 1
        cc["currencies"].add(cur)
        cc["tokens"].add(tn)

        cu = by_currency_raw[cur]
        cu["market_cap_usd"] += m
        cu["market_cap_local"] += float(d["circulating_supply_local"] or 0.0)
        cu["deployments_count"] += 1
        cu["regions"].add(reg)
        cu["tokens"].add(tn)

        tk = by_token_raw[tn]
        tk["region"] = tk["region"] or reg
        tk["country"] = tk["country"] or cnt
        tk["currency"] = tk["currency"] or cur
        if d["supply_basis"] == "circulating":
            tk["supply_basis"] = "circulating"
        tk["market_cap_usd"] += m
        tk["circulating_supply_local"] += float(d["circulating_supply_local"] or 0.0)
        tk["deployments_count"] += 1
        if ch not in tk["chains"]:
            tk["chains"].append(ch)

        chn = by_chain_raw[ch]
        chn["market_cap_usd"] += m
        chn["deployments_count"] += 1
        chn["regions"].add(reg)

    total_mcap = round(sum(d["market_cap_usd"] for d in deployments), 2)

    # Regional rollups with HHI concentration & top-token share
    by_region = []
    region_mcap_map: dict[str, float] = {}
    for reg, info in by_region_raw.items():
        rm = round(info["market_cap_usd"], 2)
        region_mcap_map[reg] = rm
        tok_shares = [((v / rm) * 100.0) for v in info["tokens"].values() if rm > 0]
        top_tok, top_tok_val = max(info["tokens"].items(), key=lambda kv: kv[1]) if info["tokens"] else ("", 0.0)
        by_region.append({
            "region": reg,
            "market_cap_usd": rm,
            "share_of_global_pct": round((rm / total_mcap) * 100.0, 2) if total_mcap else 0.0,
            "deployments_count": info["deployments_count"],
            "unique_tokens_count": len(info["tokens"]),
            "unique_currencies_count": len(info["currencies"]),
            "unique_countries_count": len(info["countries"]),
            "chains_count": len(info["chains"]),
            "hhi_concentration": _compute_hhi(tok_shares),
            "top_token": top_tok,
            "top_token_share_pct": round((top_tok_val / rm) * 100.0, 2) if rm else 0.0,
            "circulating_audited_count": info["circulating_count"],
            "raw_supply_count": info["raw_supply_count"],
        })
    by_region.sort(key=lambda x: -x["market_cap_usd"])

    # Africa vs other regions ratio multipliers
    africa_mcap = region_mcap_map.get("Africa", 0.0)
    africa_ratios = {}
    if africa_mcap > 0:
        for reg, rm in sorted(region_mcap_map.items(), key=lambda kv: -kv[1]):
            if reg != "Africa":
                africa_ratios[reg] = round(rm / africa_mcap, 2)

    by_country = sorted(
        [
            {
                "country": k,
                "region": v["region"],
                "market_cap_usd": round(v["market_cap_usd"], 2),
                "share_of_global_pct": round((v["market_cap_usd"] / total_mcap) * 100.0, 2) if total_mcap else 0.0,
                "deployments_count": v["deployments_count"],
                "tokens_count": len(v["tokens"]),
                "currencies": sorted(v["currencies"]),
            }
            for k, v in by_country_raw.items()
        ],
        key=lambda x: -x["market_cap_usd"],
    )

    by_currency = sorted(
        [
            {
                "currency": k,
                "market_cap_usd": round(v["market_cap_usd"], 2),
                "market_cap_local": round(v["market_cap_local"], 2),
                "share_of_global_pct": round((v["market_cap_usd"] / total_mcap) * 100.0, 2) if total_mcap else 0.0,
                "deployments_count": v["deployments_count"],
                "tokens_count": len(v["tokens"]),
                "regions": sorted(v["regions"]),
                "fx_local_per_usd": round(1.0 / fx[k], 4) if fx.get(k) else None,
            }
            for k, v in by_currency_raw.items()
        ],
        key=lambda x: -x["market_cap_usd"],
    )

    by_token = sorted(
        [
            {
                "token_name": k,
                "region": v["region"],
                "country": v["country"],
                "currency": v["currency"],
                "supply_basis": v["supply_basis"],
                "market_cap_usd": round(v["market_cap_usd"], 2),
                "circulating_supply_local": round(v["circulating_supply_local"], 2),
                "share_of_global_pct": round((v["market_cap_usd"] / total_mcap) * 100.0, 2) if total_mcap else 0.0,
                "deployments_count": v["deployments_count"],
                "chains": sorted(v["chains"]),
            }
            for k, v in by_token_raw.items()
        ],
        key=lambda x: -x["market_cap_usd"],
    )

    by_chain = sorted(
        [
            {
                "chain": k,
                "market_cap_usd": round(v["market_cap_usd"], 2),
                "share_of_global_pct": round((v["market_cap_usd"] / total_mcap) * 100.0, 2) if total_mcap else 0.0,
                "deployments_count": v["deployments_count"],
                "regions_count": len(v["regions"]),
            }
            for k, v in by_chain_raw.items()
        ],
        key=lambda x: -x["market_cap_usd"],
    )

    # Persist daily historical snapshots & compute rolling growth deltas
    hist_state = load_state(s3, bucket, "global_stablecoins/daily_history") if s3 is not None else {}
    hist_rows = [r for r in hist_state.get("rows", []) if r.get("date") != today_str]
    hist_rows.append({
        "date": today_str,
        "total_market_cap_usd": total_mcap,
        "by_region": {r["region"]: r["market_cap_usd"] for r in by_region},
        "by_currency": {c["currency"]: c["market_cap_usd"] for c in by_currency},
        "by_chain": {ch["chain"]: ch["market_cap_usd"] for ch in by_chain},
        "by_token": {t["token_name"]: t["market_cap_usd"] for t in by_token[:40]},
    })
    hist_rows.sort(key=lambda r: r["date"])

    growth = {
        "d7": _compute_delta(hist_rows, today_date, 7, total_mcap),
        "d30": _compute_delta(hist_rows, today_date, 30, total_mcap),
        "y1": _compute_delta(hist_rows, today_date, 365, total_mcap),
    }

    payload = {
        "updated_at": now_iso,
        "deployments_count": len(deployments),
        "regions_count": len(by_region),
        "countries_count": len(by_country),
        "currencies_count": len(by_currency),
        "tokens_count": len(by_token),
        "chains_count": len(by_chain),
        "total_market_cap_usd": total_mcap,
        "global_hhi": _compute_hhi([t["share_of_global_pct"] for t in by_token]),
        "growth": growth,
        "africa_vs_regions_ratio": africa_ratios,
        "methodology": {
            "africa_supply_basis": "Reuses audited circulating supply (treasury & bridge locks excluded) directly from public/stablecoins/overview.json with zero duplicate RPC calls.",
            "global_supply_basis": "Non-African tokens start as raw_total_supply (totalSupply * live FX) unless exclude_holders are configured in private config/global_stablecoins.json.",
            "hhi_definition": "Herfindahl-Hirschman Index (0-10,000) measuring token supply concentration inside a region or globally (<1500 competitive, 1500-2500 moderate, >2500 concentrated).",
        },
        "history": hist_rows,
        "by_region": by_region,
        "by_country": by_country,
        "by_currency": by_currency,
        "by_token": by_token,
        "by_chain": by_chain,
        "deployments": sorted(deployments, key=lambda x: -float(x["market_cap_usd"] or 0.0)),
    }

    if upload:
        save_state(s3, bucket, "global_stablecoins/daily_history", {"updated_at": now_iso, "rows": hist_rows})
        key = "public/global-stablecoins/overview.json"
        s3.put_object(
            Bucket=bucket,
            Key=key,
            Body=json.dumps(payload, separators=(",", ":")).encode("utf-8"),
            ContentType="application/json; charset=utf-8",
            CacheControl="public, max-age=300, s-maxage=300",
        )
        log.info(
            "Uploaded %s (%d deployments, %d regions, $%s total non-USD market cap)",
            key, len(deployments), len(by_region), f"{total_mcap:,.2f}",
        )
    return payload
