"""Standalone African local-stablecoin collector & venue-share analyzer.

Reads token deployments from private R2 config/stablecoins.json, computes:
  - total_supply (local & USD)
  - circulating_supply (local & USD; subtracts configured treasury/excluded & dead wallets)
  - market_cap_local & market_cap_usd (real circulating_supply * live FX rate)
  - fx_rate (usd_per_unit & local_per_usd)
  - venue_usage_by_token (each public venue's volume, % share, turnover vs supply,
    and daily_venue_share computed straight from curated Parquet with 0 extra RPC calls)

Publishes to:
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

import duckdb
import requests

from .r2 import get_bucket, load_env, load_state, make_s3, save_state, sync_config_from_r2

log = logging.getLogger("ledger-sync.stablecoins")
ROOT = Path(__file__).resolve().parent.parent
CACHE = ROOT / ".cache" / "curated"

DEAD_ADDRS = (
    "0x0000000000000000000000000000000000000000",
    "0x000000000000000000000000000000000000dead",
)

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
    "ethereum": "https://ethereum-rpc.publicnode.com",
    "base": "https://mainnet.base.org",
    "polygon": "https://polygon-bor-rpc.publicnode.com",
    "bnb": "https://bsc-dataseed.binance.org",
    "celo": "https://forno.celo.org",
    "arc": "https://rpc.mainnet.arc.io",
    "assetchain": "https://mainnet-rpc.assetchain.org",
    "monad": "https://rpc2.monad.xyz",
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


def _evm_url(chain: str, api_key: str) -> str | None:
    if chain in EVM_HOSTS and api_key:
        return EVM_HOSTS[chain].format(key=api_key)
    return PUBLIC_RPCS.get(chain)


def _evm_supply_and_excluded(chain: str, contract: str, decimals: int, exclude_holders: list[str], api_key: str) -> tuple[float | None, float, list[dict]]:
    urls = []
    primary = _evm_url(chain, api_key)
    if primary:
        urls.append(primary)
    pub = PUBLIC_RPCS.get(chain)
    if pub and pub not in urls:
        urls.append(pub)
    if not urls:
        return None, 0.0, []

    url = None
    res = None
    for candidate in urls:
        attempt = _rpc(candidate, "eth_call", [{"to": contract, "data": "0x18160ddd"}, "latest"])
        if isinstance(attempt, str) and attempt.startswith("0x") and len(attempt) > 2:
            url = candidate
            res = attempt
            break
    if not url or not res:
        return None, 0.0, []
    total_supply = int(res, 16) / (10 ** decimals)

    check_addrs = list(dict.fromkeys([a.lower() for a in exclude_holders] + list(DEAD_ADDRS)))
    excluded_total = 0.0
    excluded_details = []
    for addr in check_addrs:
        data = "0x70a08231" + addr.replace("0x", "").zfill(64)
        bres = _rpc(url, "eth_call", [{"to": contract, "data": data}, "latest"])
        if isinstance(bres, str) and bres.startswith("0x") and len(bres) > 2:
            bal = int(bres, 16) / (10 ** decimals)
            if bal > 0:
                excluded_total += bal
                excluded_details.append({"address": addr, "balance_local": round(bal, 2), "is_treasury": addr not in DEAD_ADDRS})
        time.sleep(0.08)

    return total_supply, excluded_total, excluded_details


def _stellar_supply(asset_code: str, issuer: str) -> tuple[float | None, float, list[dict]]:
    """Fetch circulating supply for a Stellar asset from Horizon."""
    try:
        url = f"https://horizon.stellar.org/assets?asset_code={asset_code}&asset_issuer={issuer}"
        r = requests.get(url, headers={"User-Agent": "AfricaChainIndex/1.0"}, timeout=15)
        if r.status_code != 200:
            return None, 0.0, []
        recs = (r.json().get("_embedded") or {}).get("records") or []
        if not recs:
            return None, 0.0, []
        bals = recs[0].get("balances") or {}
        amt = float(bals.get("authorized", 0) or 0) + float(bals.get("authorized_to_maintain_liabilities", 0) or 0)
        return amt, 0.0, []
    except Exception:
        return None, 0.0, []


def _solana_supply(mint: str, api_key: str) -> tuple[float | None, float, list[dict]]:
    urls = [f"https://solana-mainnet.g.alchemy.com/v2/{api_key}", SOLANA_PUBLIC] if api_key else [SOLANA_PUBLIC]
    for url in urls:
        res = _rpc(url, "getTokenSupply", [mint])
        if isinstance(res, dict) and isinstance(res.get("value"), dict):
            ui = res["value"].get("uiAmount")
            if ui is not None:
                return float(ui), 0.0, []
    return None, 0.0, []


def _solana_top_holders(mint: str, circ_supply: float | None, api_key: str) -> tuple[list[dict], float | None]:
    urls = [f"https://solana-mainnet.g.alchemy.com/v2/{api_key}", SOLANA_PUBLIC] if api_key else [SOLANA_PUBLIC]
    vals = None
    for url in urls:
        res = _rpc(url, "getTokenLargestAccounts", [mint])
        v = res.get("value") if isinstance(res, dict) else None
        if isinstance(v, list) and v:
            vals = v
            break
    if not vals:
        return [], None
    holders: list[dict] = []
    denom = circ_supply if (circ_supply and circ_supply > 0) else sum(float(i.get("uiAmountString") or i.get("uiAmount") or 0.0) for i in vals)
    for item in vals[:20]:
        amt = float(item.get("uiAmountString") or item.get("uiAmount") or 0.0)
        if amt <= 0:
            continue
        pct = round((amt / denom) * 100.0, 2) if denom > 0 else 0.0
        holders.append({"address": item.get("address", ""), "balance_local": round(amt, 2), "share_pct": pct})
    top5_pct = round(min(100.0, sum(h["share_pct"] or 0.0 for h in holders[:5])), 2) if holders else None
    return holders, top5_pct


def _ethereum_top_holders(
    contract: str,
    decimals: int,
    circ_supply: float | None,
    exclude_holders: list[str] | None = None,
) -> tuple[list[dict], float | None]:
    """Fetch top 20 circulating ERC-20 holders on Ethereum mainnet via Ethplorer freekey."""
    try:
        url = f"https://api.ethplorer.io/getTopTokenHolders/{contract}?apiKey=freekey&limit=50"
        r = requests.get(url, headers={"User-Agent": "AfricaChainIndex/1.0"}, timeout=15)
        if r.status_code != 200:
            return [], None
        vals = r.json().get("holders") or []
        if not isinstance(vals, list) or not vals:
            return [], None
        excluded_set = {a.lower() for a in (exclude_holders or [])} | set(DEAD_ADDRS)
        holders: list[dict] = []
        scale = 10 ** decimals
        for item in vals:
            addr = str(item.get("address", "")).lower()
            if addr in excluded_set:
                continue
            raw_bal = item.get("rawBalance") or item.get("balance")
            if raw_bal is None:
                continue
            amt = float(raw_bal) / scale
            if amt <= 0:
                continue
            pct = round((amt / circ_supply) * 100.0, 2) if (circ_supply and circ_supply > 0) else item.get("share")
            holders.append({"address": addr, "balance_local": round(amt, 2), "share_pct": pct})
            if len(holders) >= 20:
                break
        top5_pct = round(min(100.0, sum(float(h["share_pct"] or 0.0) for h in holders[:5])), 2) if holders else None
        return holders, top5_pct
    except Exception:
        return [], None


def _evm_top_holders_via_rpc(
    chain: str,
    contract: str,
    decimals: int,
    circ_supply: float | None,
    exclude_holders: list[str],
    api_key: str,
) -> tuple[list[dict], float | None]:
    """Discover active ERC-20 wallets via Transfer logs / Alchemy and verify live balanceOf."""
    url = _evm_url(chain, api_key)
    if not url:
        return [], None
    excl = {a.lower() for a in exclude_holders} | set(DEAD_ADDRS)
    candidates: set[str] = set()

    # Fast path: Alchemy asset transfers (works on Base, BNB, Polygon, Celo, etc.)
    if "alchemy.com" in url:
        page_key = None
        for _ in range(3):
            params: dict = {
                "fromBlock": "0x0",
                "toBlock": "latest",
                "contractAddresses": [contract],
                "category": ["erc20"],
                "order": "desc",
                "maxCount": "0x3e8",
                "withMetadata": False,
            }
            if page_key:
                params["pageKey"] = page_key
            res = _rpc(url, "alchemy_getAssetTransfers", [params], retries=2)
            if not isinstance(res, dict):
                break
            txs = res.get("transfers") or []
            for tx in txs:
                to_addr = str(tx.get("to") or "").lower()
                if to_addr.startswith("0x") and len(to_addr) == 42 and to_addr not in excl:
                    candidates.add(to_addr)
            page_key = res.get("pageKey")
            if not page_key or len(candidates) >= 250:
                break
            time.sleep(0.08)

    # Fallback: eth_getLogs Transfer topic on recent blocks (handles Arc & public RPCs)
    if not candidates:
        head_hex = _rpc(url, "eth_blockNumber", [], retries=2)
        if isinstance(head_hex, str) and head_hex.startswith("0x"):
            head = int(head_hex, 16)
            step = 50_000
            for end in range(head, max(head - 500_000, 0), -step):
                start = max(end - step + 1, 0)
                logs = _rpc(
                    url,
                    "eth_getLogs",
                    [
                        {
                            "fromBlock": hex(start),
                            "toBlock": hex(end),
                            "address": contract,
                            "topics": ["0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"],
                        }
                    ],
                    retries=2,
                )
                if isinstance(logs, list):
                    for lg in logs:
                        topics = lg.get("topics") or []
                        if len(topics) >= 3:
                            to_addr = ("0x" + topics[2][-40:]).lower()
                            if to_addr not in excl:
                                candidates.add(to_addr)
                if len(candidates) >= 200:
                    break
                time.sleep(0.06)

    if not candidates:
        return [], None

    # Verify live exact onchain balanceOf for candidate wallets via JSON-RPC batch
    addrs = sorted(candidates)[:250]
    scale = 10 ** decimals
    balances: list[tuple[str, float]] = []
    batch_size = 50
    for i in range(0, len(addrs), batch_size):
        chunk = addrs[i : i + batch_size]
        batch = [
            {
                "jsonrpc": "2.0",
                "id": idx,
                "method": "eth_call",
                "params": [{"to": contract, "data": "0x70a08231" + a.replace("0x", "").zfill(64)}, "latest"],
            }
            for idx, a in enumerate(chunk)
        ]
        try:
            r = requests.post(url, json=batch, timeout=20)
            r.raise_for_status()
            resp = r.json()
            if isinstance(resp, list):
                for item in resp:
                    idx = item.get("id")
                    val = item.get("result")
                    if isinstance(idx, int) and 0 <= idx < len(chunk) and isinstance(val, str) and val.startswith("0x") and len(val) > 2:
                        amt = int(val, 16) / scale
                        if amt > 0:
                            balances.append((chunk[idx], amt))
        except Exception:
            pass
        time.sleep(0.08)

    if not balances:
        return [], None

    balances.sort(key=lambda x: -x[1])
    holders: list[dict] = []
    for addr, amt in balances[:20]:
        pct = round((amt / circ_supply) * 100.0, 2) if (circ_supply and circ_supply > 0) else None
        holders.append({"address": addr, "balance_local": round(amt, 2), "share_pct": pct})
    top5_pct = round(sum(float(h["share_pct"] or 0.0) for h in holders[:5]), 2) if (circ_supply and circ_supply > 0 and holders) else None
    return holders, top5_pct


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


def _compute_venue_usage(tracked_tokens: set[str], fx: dict[str, float], token_currency: dict[str, str], circulating_usd_by_token: dict[str, float]) -> dict[str, dict]:
    """Cross-reference curated R2 Parquet cache to compute each public venue's share of local-stablecoin volume."""
    if not CACHE.exists():
        return {}
    projects_path = ROOT / "config" / "projects.json"
    public_ids: set[str] = set()
    if projects_path.exists():
        pcfg = json.loads(projects_path.read_text(encoding="utf-8"))
        for entry in pcfg.values():
            if entry.get("visibility", "public") == "public":
                public_ids.add(entry["project_id"])

    files_by_pid: dict[str, list[str]] = defaultdict(list)
    for p in CACHE.rglob("*.parquet"):
        rel = p.relative_to(CACHE).parts
        if "transfers" not in rel:
            continue
        pid = rel[2] if len(rel) >= 4 and rel[0] == "curated" and rel[1] in ("evm", "solana", "tron") else (rel[1] if len(rel) >= 3 else "")
        if pid and (not public_ids or pid in public_ids):
            files_by_pid[pid].append(p.as_posix())

    con = duckdb.connect()
    token_upper = sorted(t.upper() for t in tracked_tokens)
    quoted_tokens = ", ".join(f"'{t}'" for t in token_upper)
    usage: dict[str, dict] = defaultdict(lambda: {"total_venue_volume_local": 0.0, "total_venue_volume_usd": 0.0, "venues": [], "daily_venue_share": []})
    daily_agg: dict[tuple[str, str], list[dict]] = defaultdict(list)

    for pid, files in sorted(files_by_pid.items()):
        try:
            rows = con.execute(
                f"""
                SELECT
                    upper(token) AS tok,
                    coalesce(sum(amount), 0) AS vol_local,
                    count(*)::BIGINT AS txs
                FROM read_parquet({files}, union_by_name=true)
                WHERE direction = 'in'
                  AND upper(token) IN ({quoted_tokens})
                  AND coalesce(amount, 0) > 0.01
                GROUP BY 1
                """
            ).fetchall()
            for tok, vol_local, txs in rows:
                if not vol_local:
                    continue
                curr = token_currency.get(tok, "NGN")
                usd_rate = fx.get(curr, 0.0)
                vol_usd = round(float(vol_local) * usd_rate, 2)
                usage[tok]["venues"].append({
                    "venue_id": pid,
                    "volume_local": round(float(vol_local), 2),
                    "volume_usd": vol_usd,
                    "transfers": int(txs),
                })
                usage[tok]["total_venue_volume_local"] += float(vol_local)
                usage[tok]["total_venue_volume_usd"] += vol_usd

            drows = con.execute(
                f"""
                SELECT
                    upper(token) AS tok,
                    CAST(block_time AS DATE)::VARCHAR AS day,
                    coalesce(sum(amount), 0) AS vol_local
                FROM read_parquet({files}, union_by_name=true)
                WHERE direction = 'in'
                  AND upper(token) IN ({quoted_tokens})
                  AND coalesce(amount, 0) > 0.01
                  AND CAST(block_time AS DATE) >= current_date - INTERVAL 90 DAY
                GROUP BY 1, 2
                """
            ).fetchall()
            for tok, day, vol_local in drows:
                if vol_local:
                    daily_agg[(tok, day)].append({"venue_id": pid, "volume_local": round(float(vol_local), 2)})
        except Exception:
            continue

    out: dict[str, dict] = {}
    for tok, info in usage.items():
        tot_local = round(info["total_venue_volume_local"], 2)
        tot_usd = round(info["total_venue_volume_usd"], 2)
        circ_usd = circulating_usd_by_token.get(tok, 0.0)
        venues = sorted(info["venues"], key=lambda x: -x["volume_usd"])
        for v in venues:
            v["share_of_tracked_pct"] = round((v["volume_local"] / tot_local) * 100.0, 2) if tot_local else 0.0
            v["turnover_vs_supply"] = round((v["volume_usd"] / circ_usd), 2) if circ_usd else None

        daily_list = []
        for (t_k, day), items in sorted(daily_agg.items()):
            if t_k != tok:
                continue
            d_tot = sum(x["volume_local"] for x in items)
            for x in items:
                x["share_pct"] = round((x["volume_local"] / d_tot) * 100.0, 2) if d_tot else 0.0
            daily_list.append({
                "date": day,
                "total_local": round(d_tot, 2),
                "venues": sorted(items, key=lambda x: -x["volume_local"]),
            })

        out[tok] = {
            "total_tracked_venue_volume_local": tot_local,
            "total_tracked_venue_volume_usd": tot_usd,
            "turnover_vs_circulating": round((tot_usd / circ_usd), 2) if circ_usd else None,
            "venues": venues,
            "daily_venue_share_90d": daily_list,
        }
    return out


def collect_stablecoins(sync_config: bool = False, upload: bool = True) -> dict:
    env = load_env(ROOT / ".env")
    bucket = get_bucket(env)
    api_key = os.environ.get("ALCHEMY_API_KEY") or env.get("ALCHEMY_API_KEY", "")
    s3 = make_s3(env)

    if sync_config:
        n = sync_config_from_r2(s3, bucket, ROOT / "config")
        log.info("Synced %d config files from R2", n)

    if not CACHE.exists() or not any(CACHE.rglob("*.parquet")):
        try:
            from .build_snapshots import sync_curated_cache
            sync_curated_cache(s3, bucket)
        except Exception as exc:
            log.warning("Could not sync curated Parquet cache: %s", exc)

    cfg_path = ROOT / "config" / "stablecoins.json"
    if not cfg_path.exists():
        log.warning("No config/stablecoins.json found; skipping stablecoins collection.")
        return {}

    tokens = json.loads(cfg_path.read_text(encoding="utf-8"))
    fx = _load_latest_fx(s3, bucket)
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    deployments = []
    by_token = defaultdict(lambda: {
        "total_supply_local": 0.0,
        "circulating_supply_local": 0.0,
        "market_cap_local": 0.0,
        "market_cap_usd": 0.0,
        "chains": [],
        "currency": "",
        "country": "",
        "full_name": "",
        "excluded_treasury_local": 0.0,
        "excluded_wallets": [],
    })
    by_currency = defaultdict(lambda: {"market_cap_local": 0.0, "market_cap_usd": 0.0})
    by_chain = defaultdict(float)
    token_currency: dict[str, str] = {}

    for tok in tokens:
        chain = tok["chain"].lower()
        addr = tok["address"]
        dec = int(tok.get("decimals", 18))
        currency = tok["currency"].upper()
        name = tok["token_name"]
        full_name = tok.get("full_name", name)
        country = tok.get("country", "")
        excl = tok.get("exclude_holders") or []

        top_holders: list[dict] = []
        top5_pct: float | None = None
        if chain == "solana":
            total_sup, excl_amt, excl_details = _solana_supply(addr, api_key)
            circ_sup = max(0.0, (total_sup or 0.0) - excl_amt) if total_sup is not None else None
            top_holders, top5_pct = _solana_top_holders(addr, circ_sup, api_key)
        elif chain == "stellar":
            asset_code = tok.get("asset_code") or name.upper()
            total_sup, excl_amt, excl_details = _stellar_supply(asset_code, addr)
            circ_sup = max(0.0, (total_sup or 0.0) - excl_amt) if total_sup is not None else None
        else:
            total_sup, excl_amt, excl_details = _evm_supply_and_excluded(chain, addr, dec, excl, api_key)
            circ_sup = max(0.0, (total_sup or 0.0) - excl_amt) if total_sup is not None else None
            if chain == "ethereum":
                top_holders, top5_pct = _ethereum_top_holders(addr, dec, circ_sup, excl)
                time.sleep(0.55)  # Ethplorer freekey rate limit (~2 req/s)
            if not top_holders:
                top_holders, top5_pct = _evm_top_holders_via_rpc(chain, addr, dec, circ_sup, excl, api_key)
        time.sleep(0.12)

        usd_rate = fx.get(currency, 0.0)
        local_per_usd = round(1.0 / usd_rate, 4) if usd_rate > 0 else None
        mcap_usd = round((circ_sup or 0.0) * usd_rate, 2) if circ_sup is not None else 0.0
        total_usd = round((total_sup or 0.0) * usd_rate, 2) if total_sup is not None else 0.0
        token_currency[name.upper()] = currency

        deployments.append(
            {
                "token_name": name,
                "full_name": full_name,
                "chain": chain,
                "address": addr,
                "currency": currency,
                "country": country,
                "decimals": dec,
                "total_supply_local": round(total_sup, 2) if total_sup is not None else None,
                "total_supply_usd": total_usd,
                "circulating_supply_local": round(circ_sup, 2) if circ_sup is not None else None,
                "circulating_supply_usd": mcap_usd,
                "market_cap_local": round(circ_sup, 2) if circ_sup is not None else None,
                "market_cap_usd": mcap_usd,
                "excluded_treasury_local": round(excl_amt, 2),
                "excluded_wallets": excl_details,
                "top_holders": top_holders,
                "top5_concentration_pct": top5_pct,
                "fx_usd_per_unit": round(usd_rate, 8) if usd_rate else None,
                "fx_local_per_usd": local_per_usd,
                "note": tok.get("note", ""),
            }
        )
        if total_sup is not None and circ_sup is not None:
            g = by_token[name]
            g["total_supply_local"] = round(g["total_supply_local"] + total_sup, 2)
            g["circulating_supply_local"] = round(g["circulating_supply_local"] + circ_sup, 2)
            g["market_cap_local"] = round(g["market_cap_local"] + circ_sup, 2)
            g["market_cap_usd"] = round(g["market_cap_usd"] + mcap_usd, 2)
            g["excluded_treasury_local"] = round(g["excluded_treasury_local"] + excl_amt, 2)
            g["excluded_wallets"].extend(excl_details)
            g["currency"] = currency
            g["country"] = country
            g["full_name"] = full_name
            if chain not in g["chains"]:
                g["chains"].append(chain)
            by_currency[currency]["market_cap_local"] = round(by_currency[currency]["market_cap_local"] + circ_sup, 2)
            by_currency[currency]["market_cap_usd"] = round(by_currency[currency]["market_cap_usd"] + mcap_usd, 2)
            by_chain[chain] += mcap_usd

    circ_usd_by_tok = {k.upper(): v["market_cap_usd"] for k, v in by_token.items()}
    venue_usage = _compute_venue_usage(set(token_currency.keys()), fx, token_currency, circ_usd_by_tok)

    total_mcap = round(sum(d["market_cap_usd"] for d in deployments), 2)
    today_date = now_iso[:10]
    hist_state = load_state(s3, bucket, "stablecoins/daily_history") if s3 is not None else {}
    hist_rows = [r for r in hist_state.get("rows", []) if r.get("date") != today_date]
    hist_rows.append(
        {
            "date": today_date,
            "total_market_cap_usd": total_mcap,
            "by_token": {k: round(v["market_cap_usd"], 2) for k, v in by_token.items()},
            "by_currency": {k: round(v["market_cap_usd"], 2) for k, v in by_currency.items()},
            "by_chain": {k: round(v, 2) for k, v in by_chain.items()},
        }
    )
    hist_rows.sort(key=lambda r: r["date"])

    # Compute 30D net issuance summary from daily market-cap history (0 extra RPC calls)
    issuance_summary: list[dict] = []
    if len(hist_rows) >= 2:
        prev_row = hist_rows[max(0, len(hist_rows) - 31)]
        curr_row = hist_rows[-1]
        for tok_name in sorted(by_token.keys()):
            prev_usd = float((prev_row.get("by_token") or {}).get(tok_name, 0.0))
            curr_usd = float((curr_row.get("by_token") or {}).get(tok_name, 0.0))
            delta_usd = round(curr_usd - prev_usd, 2)
            delta_pct = round((delta_usd / prev_usd) * 100.0, 2) if prev_usd > 0 else None
            issuance_summary.append(
                {
                    "token_name": tok_name,
                    "baseline_date": prev_row.get("date"),
                    "current_usd": round(curr_usd, 2),
                    "baseline_usd": round(prev_usd, 2),
                    "net_change_usd": delta_usd,
                    "net_change_pct": delta_pct,
                }
            )
        issuance_summary.sort(key=lambda x: -abs(x["net_change_usd"]))

    payload = {
        "updated_at": now_iso,
        "deployments_count": len(deployments),
        "total_market_cap_usd": total_mcap,
        "history": hist_rows,
        "issuance_summary": issuance_summary,
        "methodology": {
            "market_cap_definition": "Real circulating_supply (totalSupply minus known unissued treasury, zero, and dead addresses) multiplied by live USD FX rate.",
            "venue_share_note": "venue_usage_by_token shows each public venue's share of tracked onchain inflow volume for that local stablecoin (0 double-counting).",
            "top_holders_note": "Top-20 holder balances & top-5 concentration are indexed on Solana (getTokenLargestAccounts), Ethereum mainnet (Ethplorer), and all other EVM chains (Base, BNB, Polygon, Celo, Arc) via live balanceOf verification on recent Transfer recipients.",
        },
        "by_token": sorted(
            [
                {
                    "token_name": k,
                    **v,
                    "fx_local_per_usd": round(1.0 / fx[v["currency"]], 4) if fx.get(v["currency"]) else None,
                    "venue_usage": venue_usage.get(k.upper()),
                }
                for k, v in by_token.items()
            ],
            key=lambda x: -x["market_cap_usd"],
        ),
        "by_currency": [
            {
                "currency": k,
                "market_cap_local": v["market_cap_local"],
                "market_cap_usd": v["market_cap_usd"],
                "fx_local_per_usd": round(1.0 / fx[k], 4) if fx.get(k) else None,
            }
            for k, v in sorted(by_currency.items(), key=lambda x: -x[1]["market_cap_usd"])
        ],
        "by_chain": [
            {"chain": k, "market_cap_usd": round(v, 2), "share_pct": round((v / total_mcap) * 100.0, 2) if total_mcap else 0.0}
            for k, v in sorted(by_chain.items(), key=lambda x: -x[1])
        ],
        "deployments": sorted(deployments, key=lambda x: -(x["market_cap_usd"] or 0.0)),
    }

    if upload:
        save_state(s3, bucket, "stablecoins/daily_history", {"updated_at": now_iso, "rows": hist_rows})
        key = "public/stablecoins/overview.json"
        s3.put_object(
            Bucket=bucket,
            Key=key,
            Body=json.dumps(payload, separators=(",", ":")).encode("utf-8"),
            ContentType="application/json; charset=utf-8",
            CacheControl="public, max-age=300, s-maxage=300",
        )
        log.info("Uploaded %s (%d deployments, $%s real circulating market cap)", key, len(deployments), f"{total_mcap:,.2f}")
    return payload
