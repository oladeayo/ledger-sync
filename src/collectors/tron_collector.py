"""Tron TRC-20 collector using TronGrid REST API (free, optional TRONGRID_API_KEY)."""

from __future__ import annotations

import time
from datetime import datetime, timezone

import requests

TRONGRID_BASE = "https://api.trongrid.io"
MIN_USD_DUST = 0.01


def _get_json(url: str, params: dict, headers: dict, retries: int = 4) -> dict:
    for attempt in range(retries):
        resp = requests.get(url, params=params, headers=headers, timeout=30)
        if resp.status_code == 429 and attempt < retries - 1:
            time.sleep(1.5 * (attempt + 1))
            continue
        resp.raise_for_status()
        return resp.json()
    return {}


def collect_tron_trc20(
    project_id: str,
    wallets: list[str],
    token_names: list[str],
    token_cfg: dict,
    api_key: str | None = None,
    min_timestamp_ms: int = 0,
    max_pages_per_wallet: int = 20,
) -> tuple[list[dict], int]:
    """Fetch TRC-20 transfers strictly filtered to verified Tron contracts."""
    cmap = {
        token_cfg[name]["contract"]: {
            "symbol": name,
            "decimals": int(token_cfg[name].get("decimals", 6)),
            "stablecoin": bool(token_cfg[name].get("stablecoin", True)),
        }
        for name in token_names
        if name in token_cfg
    }
    if not cmap:
        return [], min_timestamp_ms

    headers = {"User-Agent": "ledger-sync/1.0"}
    if api_key:
        headers["TRON-PRO-API-KEY"] = api_key

    ingested_at = datetime.now(timezone.utc)
    max_ts = min_timestamp_ms
    seen = set()
    rows = []

    for wallet in wallets:
        url = f"{TRONGRID_BASE}/v1/accounts/{wallet}/transactions/trc20"
        fingerprint = None
        for _ in range(max_pages_per_wallet):
            params: dict = {
                "limit": 200,
                "only_confirmed": "true",
                "order_by": "block_timestamp,desc",
            }
            if min_timestamp_ms > 0:
                params["min_timestamp"] = min_timestamp_ms
            if fingerprint:
                params["fingerprint"] = fingerprint

            data = _get_json(url, params, headers)
            items = data.get("data") or []
            if not items:
                break

            for tx in items:
                tinfo = tx.get("token_info") or {}
                contract = tinfo.get("address", "")
                meta = cmap.get(contract)
                if not meta:
                    continue

                raw_val = int(tx.get("value") or 0)
                amount = raw_val / (10 ** meta["decimals"])
                if amount <= MIN_USD_DUST:
                    continue

                ts_ms = int(tx.get("block_timestamp") or 0)
                if ts_ms > max_ts:
                    max_ts = ts_ms

                frm = tx.get("from", "")
                to = tx.get("to", "")
                direction = "in" if to == wallet else "out"
                tx_hash = tx.get("transaction_id", "")
                uid = (tx_hash, direction, wallet, contract)
                if uid in seen:
                    continue
                seen.add(uid)

                rows.append(
                    {
                        "project_id": project_id,
                        "project": project_id.title(),
                        "chain": "tron",
                        "dataset": "transfers",
                        "source": "trongrid_trc20",
                        "ingested_at": ingested_at,
                        "block_time": datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc) if ts_ms else ingested_at,
                        "slot": ts_ms,
                        "tx_id": tx_hash,
                        "monitored_wallet": wallet,
                        "direction": direction,
                        "from_owner": frm,
                        "to_owner": to,
                        "token": meta["symbol"],
                        "token_address": contract,
                        "amount": amount,
                        "amount_usd": amount if meta["stablecoin"] else 0.0,
                        "success": True,
                        "fee_lamports": None,
                    }
                )

            fingerprint = (data.get("meta") or {}).get("fingerprint")
            if not fingerprint:
                break

    return rows, max_ts
