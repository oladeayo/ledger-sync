"""Lightweight African local-stablecoin registry & market-cap collector.

Reads token deployments from private R2 config/stablecoins.json, queries live
onchain totalSupply() across EVM (Alchemy / public Lisk RPC) and Solana SPL,
prices each in USD via state/fx_prices.json, and publishes:
  public/stablecoins/overview.json
"""

from __future__ import annotations

import json
import logging
import os
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import requests

from .r2 import get_bucket, load_env, make_s3, sync_config_from_r2

log = logging.getLogger("ledger-sync.stablecoins")
ROOT = Path(__file__).resolve().parent.parent

EVM_HOSTS = {
    "ethereum": "https://eth-mainnet.g.alchemy.com/v2/{key}",
    "bnb": "https://bnb-mainnet.g.alchemy.com/v2/{key}",
    "base": "https://base-mainnet.g.alchemy.com/v2/{key}",
    "polygon": "https://polygon-mainnet.g.alchemy.com/v2/{key}",
    "arbitrum": "https://arb-mainnet.g.alchemy.com/v2/{key}",
    "optimism": "https://opt-mainnet.g.alchemy.com/v2/{key}",
    "avalanche": "https://avax-mainnet.g.alchemy.com/v2/{key}",
    "celo": "https://celo-mainnet.g.alchemy.com/v2/{key}",
}
PUBLIC_RPCS = {
    "lisk": "https://rpc.api.lisk.com",
    "celo": "https://forno.celo.org",
}
SOLANA_PUBLIC = "https://api.mainnet-beta.solana.com"


def _rpc(url: str, method: str, params: list, retries: int = 3):
    payload = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    for attempt in range(retries):
        try:
            r = requests.post(url, json=payload, timeout=20)
            if r.status_code == 429 and attempt < retries - 1:
                time.sleep(1.5 * (attempt + 1))
                continue
            r.raise_for_status()
            data = r.json()
            if "error" in data:
                return None
            return data.get("result")
        except Exception:
            if attempt == retries - 1:
                return None
            time.sleep(1.0)
    return None


def _evm_supply(chain: str, contract: str, decimals: int, api_key: str) -> float | None:
    if chain in EVM_HOSTS and api_key:
        url = EVM_HOSTS[chain].format(key=api_key)
    elif chain in PUBLIC_RPCS:
        url = PUBLIC_RPCS[chain]
    else:
        return None
    res = _rpc(url, "eth_call", [{"to": contract, "data": "0x18160ddd"}, "latest"])
    if isinstance(res, str) and res.startswith("0x") and len(res) > 2:
        try:
            return int(res, 16) / (10 ** decimals)
        except ValueError:
            return None
    return None


def _solana_supply(mint: str, api_key: str) -> float | None:
    url = f"https://solana-mainnet.g.alchemy.com/v2/{api_key}" if api_key else SOLANA_PUBLIC
    res = _rpc(url, "getTokenSupply", [mint])
    if isinstance(res, dict) and isinstance(res.get("value"), dict):
        ui = res["value"].get("uiAmount")
        if ui is not None:
            return float(ui)
    return None


def _load_latest_fx(s3, bucket: str) -> dict[str, float]:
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
        r = requests.get("https://open.er-api.com/v6/latest/USD", timeout=10)
        if r.status_code == 200:
            live = r.json().get("rates") or {}
            for sym, per_usd in live.items():
                if per_usd and float(per_usd) > 0:
                    rates[sym.upper()] = 1.0 / float(per_usd)
    except Exception:
        pass
    return rates


def collect_stablecoins(sync_config: bool = False, upload: bool = True) -> dict:
    env = load_env(ROOT / ".env")
    bucket = get_bucket(env)
    api_key = os.environ.get("ALCHEMY_API_KEY") or env.get("ALCHEMY_API_KEY", "")
    s3 = make_s3(env)

    if sync_config:
        n = sync_config_from_r2(s3, bucket, ROOT / "config")
        log.info("Synced %d config files from R2", n)

    cfg_path = ROOT / "config" / "stablecoins.json"
    if not cfg_path.exists():
        log.warning("No config/stablecoins.json found; skipping stablecoins collection.")
        return {}

    tokens = json.loads(cfg_path.read_text(encoding="utf-8"))
    fx = _load_latest_fx(s3, bucket)
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    deployments = []
    by_token = defaultdict(lambda: {"supply_local": 0.0, "market_cap_usd": 0.0, "chains": [], "currency": "", "country": ""})
    by_currency = defaultdict(float)
    by_chain = defaultdict(float)

    for tok in tokens:
        chain = tok["chain"].lower()
        addr = tok["address"]
        dec = int(tok.get("decimals", 18))
        currency = tok["currency"].upper()
        name = tok["token_name"]
        country = tok.get("country", "")

        if chain == "solana":
            supply = _solana_supply(addr, api_key)
        else:
            supply = _evm_supply(chain, addr, dec, api_key)
        time.sleep(0.12)

        usd_rate = fx.get(currency, 0.0)
        mcap_usd = round((supply or 0.0) * usd_rate, 2) if supply is not None else 0.0
        sup_rounded = round(supply, 2) if supply is not None else None

        deployments.append(
            {
                "token_name": name,
                "chain": chain,
                "address": addr,
                "currency": currency,
                "country": country,
                "decimals": dec,
                "total_supply": sup_rounded,
                "usd_per_unit": round(usd_rate, 8) if usd_rate else None,
                "market_cap_usd": mcap_usd,
            }
        )
        if supply is not None:
            g = by_token[name]
            g["supply_local"] = round(g["supply_local"] + supply, 2)
            g["market_cap_usd"] = round(g["market_cap_usd"] + mcap_usd, 2)
            g["currency"] = currency
            g["country"] = country
            if chain not in g["chains"]:
                g["chains"].append(chain)
            by_currency[currency] += mcap_usd
            by_chain[chain] += mcap_usd

    total_mcap = round(sum(d["market_cap_usd"] for d in deployments), 2)
    payload = {
        "updated_at": now_iso,
        "deployments_count": len(deployments),
        "total_market_cap_usd": total_mcap,
        "by_token": sorted(
            [{"token_name": k, **v} for k, v in by_token.items()],
            key=lambda x: -x["market_cap_usd"],
        ),
        "by_currency": [
            {"currency": k, "market_cap_usd": round(v, 2)}
            for k, v in sorted(by_currency.items(), key=lambda x: -x[1])
        ],
        "by_chain": [
            {"chain": k, "market_cap_usd": round(v, 2)}
            for k, v in sorted(by_chain.items(), key=lambda x: -x[1])
        ],
        "deployments": sorted(deployments, key=lambda x: -(x["market_cap_usd"] or 0.0)),
    }

    if upload:
        key = "public/stablecoins/overview.json"
        s3.put_object(
            Bucket=bucket,
            Key=key,
            Body=json.dumps(payload, separators=(",", ":")).encode("utf-8"),
            ContentType="application/json; charset=utf-8",
            CacheControl="public, max-age=300, s-maxage=300",
        )
        log.info("Uploaded %s (%d deployments, $%s total market cap)", key, len(deployments), f"{total_mcap:,.2f}")
    return payload
