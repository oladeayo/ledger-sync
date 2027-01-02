"""Blind eth_getLogs collector for non-Alchemy EVM chains (e.g. tempo, ink, kaia).

Reads token/chain config from R2 (config/global_stablecoins.json) — zero hardcoded
token names, addresses, or keys live in this repository.
"""

from __future__ import annotations

import argparse
import json
import logging
import time
import urllib.request
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from .collect_global_activity import (
    CONFIG_KEY,
    RAW_ROWS_KEY,
    _load_fx,
    _r2_get_json,
    _rebuild_and_publish,
    _to_usd,
)
from .r2 import get_bucket, load_env, make_s3

log = logging.getLogger("ledger-sync.non-alchemy-activity")

TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
ZERO_ADDR = "0x0000000000000000000000000000000000000000"

NON_ALCHEMY_RPCS = {
    "tempo": "https://rpc.tempo.xyz",
    "ink": "https://rpc-gel.inkonchain.com",
    "kaia": "https://public-en.node.kaia.io",
}


def _rpc(url: str, method: str, params: list, retries: int = 5):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    for att in range(retries):
        try:
            req = urllib.request.Request(
                url,
                data=body,
                headers={"Content-Type": "application/json", "User-Agent": "ledger-sync/1.0"},
            )
            with urllib.request.urlopen(req, timeout=25) as r:
                res = json.loads(r.read().decode("utf-8"))
            if "error" in res:
                raise RuntimeError(str(res["error"]))
            return res.get("result")
        except Exception as e:
            msg = str(e).lower()
            if att == retries - 1:
                raise
            time.sleep(2 ** (att + 1) if ("429" in msg or "too many" in msg) else 0.7 * (att + 1))


def _block_ts(url: str, blk_num: int) -> int:
    b = _rpc(url, "eth_getBlockByNumber", [hex(blk_num), False])
    return int(b["timestamp"], 16) if b and b.get("timestamp") else 0


def _find_block_at_ts(url: str, target_ts: int, latest: int) -> int:
    lo, hi = 1, latest
    if _block_ts(url, 1) >= target_ts:
        return 1
    while lo < hi:
        mid = (lo + hi) // 2
        if _block_ts(url, mid) < target_ts:
            lo = mid + 1
        else:
            hi = mid
        if hi - lo <= 32:
            break
    return lo


def _fetch_logs(url: str, addr: str, start_b: int, end_b: int, step: int = 50000) -> list[dict]:
    logs: list[dict] = []
    cur = start_b
    cur_step = step
    while cur <= end_b:
        hi = min(end_b, cur + cur_step - 1)
        try:
            res = _rpc(
                url,
                "eth_getLogs",
                [{"address": addr, "topics": [TRANSFER_TOPIC], "fromBlock": hex(cur), "toBlock": hex(hi)}],
            )
            if res:
                logs.extend(res)
            cur = hi + 1
            if cur_step < step:
                cur_step = min(step, cur_step * 2)
        except Exception as e:
            if cur_step > 1000:
                cur_step = max(1000, cur_step // 4)
            else:
                log.warning("  skip %d-%d: %s", cur, hi, e)
                cur = hi + 1
        time.sleep(0.05)
    return logs


def run(days: int = 365, chains: list[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-7s | %(message)s", datefmt="%H:%M:%S")
    env = load_env()
    s3 = make_s3(env)
    bucket = get_bucket(env)

    cfg = _r2_get_json(s3, bucket, CONFIG_KEY, [])
    fx = _load_fx()
    rows_map = _r2_get_json(s3, bucket, RAW_ROWS_KEY, {})

    target_chains = set(chains) if chains else set(NON_ALCHEMY_RPCS.keys())
    by_chain: dict[str, list[dict]] = defaultdict(list)
    for item in cfg:
        ch = (item.get("chain") or "").lower().strip()
        if ch in target_chains and ch in NON_ALCHEMY_RPCS:
            by_chain[ch].append(item)

    start_ts = int((datetime.now(timezone.utc) - timedelta(days=days)).timestamp())
    blk_ts_cache: dict[str, int] = {}
    updated = 0

    for ch, items in sorted(by_chain.items()):
        url = NON_ALCHEMY_RPCS[ch]
        try:
            latest = int(_rpc(url, "eth_blockNumber", []), 16)
            start_b = _find_block_at_ts(url, start_ts, latest)
            log.info("[%s] scanning blocks %d -> %d (%d contracts)", ch, start_b, latest, len(items))
        except Exception as e:
            log.warning("[%s] skipped: %s", ch, e)
            continue

        for item in items:
            tok = item["token_name"]
            cur = item["currency"]
            dec = int(item.get("decimals") or 6)
            addr = item["address"]
            try:
                logs = _fetch_logs(url, addr, start_b, latest)
            except Exception as e:
                log.warning("  [%s %s] failed: %s", ch, tok, e)
                continue

            by_m = defaultdict(lambda: {"txs": 0, "vol": 0.0, "mint": 0.0, "burn": 0.0, "senders": set(), "receivers": set()})
            for lg in logs:
                bh = lg["blockNumber"]
                if bh not in blk_ts_cache:
                    blk_ts_cache[bh] = _block_ts(url, int(bh, 16))
                ym = datetime.fromtimestamp(blk_ts_cache[bh], tz=timezone.utc).strftime("%Y-%m")
                frm = "0x" + lg["topics"][1][-40:].lower()
                to = "0x" + lg["topics"][2][-40:].lower()
                val = int(lg["data"], 16) / (10 ** dec)
                m = by_m[ym]
                m["txs"] += 1
                if frm == ZERO_ADDR:
                    m["mint"] += val
                elif to == ZERO_ADDR:
                    m["burn"] += val
                else:
                    m["vol"] += val
                    m["senders"].add(frm)
                    m["receivers"].add(to)

            for ym, v in sorted(by_m.items()):
                t_usd = _to_usd(v["vol"], cur, fx)
                m_usd = _to_usd(v["mint"], cur, fx)
                b_usd = _to_usd(v["burn"], cur, fx)
                rows_map[f"{ym}|{ch}|{tok}"] = {
                    "month": ym,
                    "chain": ch,
                    "token": tok,
                    "currency": cur,
                    "transfers": v["txs"],
                    "active_senders": len(v["senders"]),
                    "active_receivers": len(v["receivers"]),
                    "transfer_vol_usd": round(t_usd, 2),
                    "mint_vol_usd": round(m_usd, 2),
                    "burn_vol_usd": round(b_usd, 2),
                    "net_mint_usd": round(m_usd - b_usd, 2),
                }
                updated += 1
            log.info("  [%s %s] %d logs -> %d months", ch, tok, len(logs), len(by_m))

        if updated > 0:
            payload = _rebuild_and_publish(s3, bucket, rows_map)
            log.info("[%s] SAVED +%d rows | global_vol=$%.2f", ch, updated, payload["totals"]["total_transfer_vol_usd"])
            updated = 0


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--days", type=int, default=365)
    p.add_argument("--chains", type=str, default="")
    args = p.parse_args()
    cf = [x.strip() for x in args.chains.split(",") if x.strip()] if args.chains else None
    run(args.days, cf)


if __name__ == "__main__":
    main()
