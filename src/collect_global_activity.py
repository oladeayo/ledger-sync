"""Blind incremental daily + resumable historical backfill collector for EVM ERC-20 Transfer activity.

Reads token/chain config from R2 (config/global_stablecoins.json) — zero hardcoded
token names, contract addresses, or keys live in this repository.

Usage:
    # Daily incremental update (last_block -> latest per chain)
    python -m src.collect_global_activity --mode daily

    # Resumable monthly backfill (safe chunk splitting + checkpoints to R2)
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
TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"

CONFIG_KEY = "config/global_stablecoins.json"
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


def _rpc(url: str, method: str, params: list, retries: int = 3):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode("utf-8")
    last_err = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, data=body, headers=HEADERS)
            with urllib.request.urlopen(req, timeout=25) as r:
                resp = json.loads(r.read().decode("utf-8"))
            if "error" in resp:
                raise RuntimeError(str(resp["error"]))
            return resp.get("result")
        except Exception as e:
            last_err = e
            msg = str(e).lower()
            # Do not spin retries on log-limit / block-range errors; caller splits range.
            if any(k in msg for k in ("more than 10000", "limit exceeded", "range", "too large", "block range", "query returned")):
                raise
            time.sleep(0.6 * (attempt + 1))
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
    # Quick lower bound probe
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


def _fetch_logs_adaptive(url: str, address: str, start_block: int, end_block: int, max_span: int = 50_000) -> list[dict]:
    """Fetch ERC-20 Transfer logs for a single contract with automatic range splitting."""
    if start_block > end_block:
        return []
    out: list[dict] = []
    cur = start_block
    span = min(max_span, end_block - cur + 1)

    while cur <= end_block:
        to_b = min(end_block, cur + span - 1)
        flt = {
            "address": address,
            "fromBlock": hex(cur),
            "toBlock": hex(to_b),
            "topics": [TRANSFER_TOPIC],
        }
        try:
            logs = _rpc(url, "eth_getLogs", [flt], retries=2) or []
            out.extend(logs)
            cur = to_b + 1
            # Slowly relax span back up after clean hits
            if span < max_span:
                span = min(max_span, int(span * 1.5))
        except Exception as e:
            msg = str(e).lower()
            if span <= 100:
                log.warning("Skipping tiny failing range %s %s-%s: %s", address, cur, to_b, e)
                cur = to_b + 1
                continue
            if any(k in msg for k in ("10000", "limit", "range", "too large", "query returned", "timeout", "504", "400")):
                span = max(100, span // 4)
            else:
                span = max(100, span // 2)
    return out


def _decode_transfer_stats(logs: list[dict], decimals: int) -> dict:
    transfers = 0
    senders: set[str] = set()
    receivers: set[str] = set()
    t_loc = 0.0
    m_loc = 0.0
    b_loc = 0.0
    scale = float(10 ** decimals)

    for lg in logs:
        if lg.get("removed"):
            continue
        topics = lg.get("topics") or []
        if len(topics) < 3:
            continue
        frm = "0x" + topics[1][-40:].lower()
        to = "0x" + topics[2][-40:].lower()
        data_hex = lg.get("data") or "0x0"
        try:
            val = int(data_hex, 16) / scale if len(data_hex) > 2 else 0.0
        except Exception:
            val = 0.0
        transfers += 1
        if frm != ZERO_ADDR:
            senders.add(frm)
        if to != ZERO_ADDR:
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
        "burn_vol_usd_local": b_loc,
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
    """Aggregate canonical rows (key = month|chain|token) and publish activity_history.json."""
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
    # Walk backwards from previous completed month
    for _ in range(n):
        m -= 1
        if m == 0:
            m = 12
            y -= 1
        out.append(f"{y:04d}-{m:02d}")
    return out


def run(mode: str, months: int, chains_filter: list[str] | None, max_tokens_per_chain: int = 0) -> None:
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

    cfg = _r2_get_json(s3, bucket, CONFIG_KEY, [])
    if not cfg:
        raise RuntimeError(f"Empty {CONFIG_KEY}")

    # Group contracts by normalized chain
    by_chain_cfg: dict[str, list[dict]] = defaultdict(list)
    for item in cfg:
        ch = _norm_chain(item.get("chain", ""))
        addr = (item.get("address") or "").lower()
        if not addr.startswith("0x") or ch not in ALCHEMY_SUBDOMAIN:
            continue
        by_chain_cfg[ch].append(item)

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
            # Cap single daily window to keep CU bounded
            if latest - start_b > 250_000:
                start_b = latest - 250_000

            log.info("[%s] daily scan %d -> %d (%d contracts)", ch, start_b, latest, len(items))
            for item in items:
                addr = item["address"].lower()
                dec = int(item.get("decimals", 18))
                tok = item["token_name"]
                cur = item["currency"].upper()
                try:
                    logs = _fetch_logs_adaptive(url, addr, start_b, latest)
                except Exception as e:
                    log.warning("  [%s/%s] failed: %s", ch, tok, e)
                    continue
                if not logs:
                    continue
                st = _decode_transfer_stats(logs, dec)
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
                b_usd = _to_usd(st["burn_vol_usd_local"], cur, fx)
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
        log.info("DAILY DONE -> $%,.2f total transfer vol across %d chains", payload["totals"]["total_transfer_vol_usd"], len(payload["chains_covered"]))
        return

    # === HISTORICAL BACKFILL MODE ===
    target_months = _recent_months(months)
    log.info("BACKFILL: %d months (%s -> %s) across %s", months, target_months[-1], target_months[0], sorted(by_chain_cfg.keys()))

    for ch, items in sorted(by_chain_cfg.items()):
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
            bf_key = f"{ch}|{ym}"
            if done_bf.get(bf_key):
                log.info("[%s %s] already backfilled — skipping", ch, ym)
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
                addr = item["address"].lower()
                dec = int(item.get("decimals", 18))
                tok = item["token_name"]
                cur = item["currency"].upper()
                try:
                    logs = _fetch_logs_adaptive(url, addr, b0, b1)
                except Exception as e:
                    log.warning("  [%s %s %s] skipped: %s", ch, ym, tok, e)
                    continue
                if not logs:
                    continue
                st = _decode_transfer_stats(logs, dec)
                if st["transfers"] == 0:
                    continue
                hits += 1
                t_usd = _to_usd(st["transfer_vol_local"], cur, fx)
                m_usd = _to_usd(st["mint_vol_local"], cur, fx)
                b_usd = _to_usd(st["burn_vol_usd_local"], cur, fx)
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
            _r2_put_json(s3, bucket, BACKFILL_KEY, done_bf)
            payload = _rebuild_and_publish(s3, bucket, rows_map)
            log.info("[%s %s] CHECKPOINT SAVED (%d active tokens | global vol=$%,.2f)", ch, ym, hits, payload["totals"]["total_transfer_vol_usd"])


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--mode", choices=["daily", "backfill"], default="daily")
    p.add_argument("--months", type=int, default=12)
    p.add_argument("--chains", type=str, default="")
    p.add_argument("--max-tokens-per-chain", type=int, default=0)
    args = p.parse_args()
    cf = [x.strip() for x in args.chains.split(",") if x.strip()] if args.chains else None
    run(args.mode, args.months, cf, args.max_tokens_per_chain)


if __name__ == "__main__":
    main()
