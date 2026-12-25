"""Generic daily EVM wallet nonce tracker.

Reads private config/wallet_nonces.json (gitignored, synced from R2),
queries eth_getTransactionCount once per wallet, appends today's reading
to state/nonces/<id>.json, and publishes <visibility>/metrics/<id>.json.
"""

from __future__ import annotations

import json
import logging
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from .r2 import get_bucket, load_env, load_state, make_s3, save_state, sync_config_from_r2

ROOT = Path(__file__).resolve().parent.parent
log = logging.getLogger("ledger-sync.nonces")

ALCHEMY_SUBDOMAINS = {
    "ethereum": "eth-mainnet",
    "eth": "eth-mainnet",
    "base": "base-mainnet",
    "polygon": "polygon-mainnet",
    "arbitrum": "arb-mainnet",
    "optimism": "opt-mainnet",
    "bnb": "bnb-mainnet",
    "bsc": "bnb-mainnet",
    "celo": "celo-mainnet",
}


def _rpc_nonce(rpc_url: str, address: str) -> tuple[int, int]:
    def call(method: str, params: list):
        payload = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
        req = urllib.request.Request(
            rpc_url,
            data=payload,
            headers={"Content-Type": "application/json", "User-Agent": "ledger-sync/1.0"},
        )
        with urllib.request.urlopen(req, timeout=20) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        if "error" in data:
            raise RuntimeError(f"RPC error in {method}: {data['error']}")
        return data["result"]

    block_num = int(call("eth_blockNumber", []), 16)
    nonce = int(call("eth_getTransactionCount", [address, hex(block_num)]), 16)
    return nonce, block_num


def _resolve_rpc_url(chain: str, api_key: str, explicit_url: str | None) -> str:
    if explicit_url:
        return explicit_url
    sub = ALCHEMY_SUBDOMAINS.get(chain.lower())
    if not sub or not api_key:
        raise ValueError(f"No RPC URL configured for chain '{chain}' (missing ALCHEMY_API_KEY or rpc_url)")
    return f"https://{sub}.g.alchemy.com/v2/{api_key}"


def _build_snapshot(entry: dict, state: dict, now_iso: str) -> dict:
    daily = sorted(state.get("daily", []), key=lambda r: r["date"])
    for idx, row in enumerate(daily):
        if idx == 0:
            row.setdefault("delta", None)
        else:
            row["delta"] = row["nonce"] - daily[idx - 1]["nonce"]

    monthly = sorted(state.get("monthly_baseline", []), key=lambda r: r["month"])
    latest = daily[-1] if daily else None
    prev_7d = daily[-8] if len(daily) >= 8 else None
    prev_30d = daily[-31] if len(daily) >= 31 else None

    return {
        "id": entry["id"],
        "label": entry.get("label", entry["id"]),
        "metric_type": "daily_wallet_nonce",
        "chain": entry["chain"],
        "address": entry["address"].lower(),
        "description": entry.get("description", ""),
        "updated_at": now_iso,
        "latest_date": latest["date"] if latest else None,
        "latest_block": latest.get("block") if latest else None,
        "cumulative_count": latest["nonce"] if latest else None,
        "delta_1d": latest.get("delta") if latest else None,
        "delta_7d": (latest["nonce"] - prev_7d["nonce"]) if (latest and prev_7d) else None,
        "delta_30d": (latest["nonce"] - prev_30d["nonce"]) if (latest and prev_30d) else None,
        "monthly_baseline": monthly,
        "daily": daily,
    }


def collect_wallet_nonces(sync_config: bool = False, upload: bool = True) -> None:
    env = load_env(ROOT / ".env")
    api_key = env.get("ALCHEMY_API_KEY", "").strip()
    bucket = get_bucket(env) if (upload or sync_config) else ""
    s3 = make_s3(env) if (upload or sync_config) else None

    if sync_config and s3 is not None:
        n = sync_config_from_r2(s3, bucket, ROOT / "config")
        log.info("Synced %d config files from R2", n)

    cfg_path = ROOT / "config" / "wallet_nonces.json"
    if not cfg_path.exists():
        log.warning("No config/wallet_nonces.json found; nothing to track.")
        return

    entries = json.loads(cfg_path.read_text(encoding="utf-8"))
    if not isinstance(entries, list):
        raise ValueError("config/wallet_nonces.json must be a JSON array")

    now = datetime.now(timezone.utc)
    today = now.strftime("%Y-%m-%d")
    now_iso = now.isoformat().replace("+00:00", "Z")
    mask_logs = env.get("CI", "").lower() == "true"

    for entry in entries:
        if not entry.get("enabled", True):
            continue
        eid = entry["id"]
        chain = entry["chain"]
        addr = entry["address"].lower()
        vis = entry.get("visibility", "private")
        if vis not in ("public", "private"):
            raise ValueError(f"{eid}: invalid visibility '{vis}'")

        rpc_url = _resolve_rpc_url(chain, api_key, entry.get("rpc_url"))
        nonce, blk = _rpc_nonce(rpc_url, addr)

        state_key = f"nonces/{eid}"
        state = load_state(s3, bucket, state_key) if s3 is not None else {}
        daily = [r for r in state.get("daily", []) if r.get("date") != today]
        daily.append({"date": today, "block": blk, "nonce": nonce})
        state["daily"] = sorted(daily, key=lambda r: r["date"])
        state["updated_at"] = now_iso

        snapshot = _build_snapshot(entry, state, now_iso)

        if upload and s3 is not None:
            save_state(s3, bucket, state_key, state)
            out_key = f"{vis}/metrics/{eid}.json"
            s3.put_object(
                Bucket=bucket,
                Key=out_key,
                Body=json.dumps(snapshot, indent=2).encode("utf-8"),
                ContentType="application/json",
            )
            if mask_logs:
                log.info("tracked entry updated (chain=%s, date=%s, uploaded=%s)", chain, today, True)
            else:
                log.info("[%s:%s] date=%s block=%s nonce=%s -> %s", eid, chain, today, f"{blk:,}", f"{nonce:,}", out_key)
        else:
            log.info("[DRY-RUN %s:%s] date=%s block=%s nonce=%s", eid, chain, today, f"{blk:,}", f"{nonce:,}")
