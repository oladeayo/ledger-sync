"""Unified Alchemy EVM collector with strict allowlists and dust filtering."""

import time
from datetime import datetime, timezone

import requests

ALCHEMY_HOSTS = {
    "ethereum": "eth-mainnet.g.alchemy.com",
    "bnb": "bnb-mainnet.g.alchemy.com",
    "base": "base-mainnet.g.alchemy.com",
    "polygon": "polygon-mainnet.g.alchemy.com",
    "arbitrum": "arb-mainnet.g.alchemy.com",
    "optimism": "opt-mainnet.g.alchemy.com",
    "avalanche": "avax-mainnet.g.alchemy.com",
    "celo": "celo-mainnet.g.alchemy.com",
}

MIN_USD_DUST = 0.01
DEFAULT_MAX_PAGES = 50
# Keep steady-state throughput under Alchemy free tier (300 CU/s).
# alchemy_getAssetTransfers costs 150 CU per call -> 0.55s spacing caps at ~272 CU/s.
CALL_SLEEP_SEC = 0.55


def _alchemy_url(chain: str, api_key: str) -> str:
    host = ALCHEMY_HOSTS[chain]
    return f"https://{host}/v2/{api_key}"


def _rpc(url: str, method: str, params: list, retries: int = 4):
    payload = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    for attempt in range(retries):
        resp = requests.post(url, json=payload, timeout=30)
        if resp.status_code == 429 and attempt < retries - 1:
            time.sleep(1.5 * (attempt + 1))
            continue
        resp.raise_for_status()
        data = resp.json()
        if "error" in data:
            raise RuntimeError(f"RPC error {method}: {data['error']}")
        return data.get("result")
    return None


def _parse_ts(raw_ts: str | None) -> datetime:
    if not raw_ts:
        return datetime.now(timezone.utc)
    return datetime.fromisoformat(raw_ts.replace("Z", "+00:00")).astimezone(timezone.utc)


def _contract_map(chain: str, token_names: list[str], token_cfg: dict) -> dict[str, dict]:
    out = {}
    for name in token_names:
        info = token_cfg.get(name, {})
        addr = info.get("contracts", {}).get(chain)
        if addr:
            out[addr.lower()] = {
                "symbol": name,
                "stablecoin": bool(info.get("stablecoin", True)),
            }
    return out


def collect_evm_erc20(
    project_id: str,
    chain: str,
    wallets: list[str],
    token_names: list[str],
    token_cfg: dict,
    api_key: str,
    from_block: int = 0,
    max_pages: int = DEFAULT_MAX_PAGES,
    directions: tuple[str, ...] = ("in", "out"),
    min_dust: float = MIN_USD_DUST,
    value_multiplier: float = 1.0,
    source_name: str = "alchemy_wallet_monitor",
) -> tuple[list[dict], int]:
    """Fetch ERC-20 transfers strictly filtered to verified token contracts."""
    if chain not in ALCHEMY_HOSTS:
        raise ValueError(f"Unsupported Alchemy chain: {chain}")
    url = _alchemy_url(chain, api_key)
    cmap = _contract_map(chain, token_names, token_cfg)
    if not cmap:
        return [], from_block

    contracts = list(cmap.keys())
    ingested_at = datetime.now(timezone.utc)
    latest_block = int(_rpc(url, "eth_blockNumber", []), 16)
    start_hex = hex(max(0, from_block))
    end_hex = hex(latest_block)

    seen = set()
    rows = []
    hit_cap = False

    dir_map = (("in", "toAddress"), ("out", "fromAddress"))
    active_dirs = [pair for pair in dir_map if pair[0] in directions]
    for wallet in wallets:
        w = wallet.lower()
        for direction, addr_key in active_dirs:
            page_key = None
            pages = 0
            while pages < max_pages:
                pages += 1
                params = {
                    "fromBlock": start_hex,
                    "toBlock": end_hex,
                    addr_key: w,
                    "contractAddresses": contracts,
                    "category": ["erc20"],
                    "withMetadata": True,
                    "excludeZeroValue": True,
                    "maxCount": "0x3e8",
                }
                if page_key:
                    params["pageKey"] = page_key
                res = _rpc(url, "alchemy_getAssetTransfers", [params]) or {}
                time.sleep(CALL_SLEEP_SEC)
                for tx in res.get("transfers", []):
                    raw_contract = (tx.get("rawContract") or {}).get("address", "").lower()
                    meta = cmap.get(raw_contract)
                    if not meta:
                        continue
                    raw_amount = float(tx.get("value") or 0.0)
                    if raw_amount <= min_dust:
                        continue
                    amount = raw_amount * value_multiplier
                    tx_hash = (tx.get("hash") or "").lower()
                    uid = (tx_hash, tx.get("uniqueId", ""), direction, w)
                    if uid in seen:
                        continue
                    seen.add(uid)

                    block_num = int(tx.get("blockNum", "0x0"), 16)
                    amount_usd = amount if meta["stablecoin"] else 0.0
                    rows.append(
                        {
                            "project_id": project_id,
                            "project": project_id.title(),
                            "chain": chain,
                            "dataset": "transfers",
                            "source": source_name,
                            "ingested_at": ingested_at,
                            "block_time": _parse_ts((tx.get("metadata") or {}).get("blockTimestamp")),
                            "slot": block_num,
                            "tx_id": tx_hash,
                            "monitored_wallet": w,
                            "direction": direction,
                            "from_owner": (tx.get("from") or "").lower(),
                            "to_owner": (tx.get("to") or "").lower(),
                            "token": meta["symbol"],
                            "token_address": raw_contract,
                            "amount": amount,
                            "amount_usd": amount_usd,
                            "success": True,
                            "fee_lamports": None,
                        }
                    )
                page_key = res.get("pageKey")
                if not page_key:
                    break
            else:
                if page_key:
                    hit_cap = True

    if hit_cap and rows:
        return rows, max(int(r["slot"]) for r in rows)
    return rows, latest_block


def collect_evm_native_internal(
    project_id: str,
    chain: str,
    wallets: list[str],
    api_key: str,
    from_block: int = 0,
    max_pages: int = DEFAULT_MAX_PAGES,
) -> tuple[list[dict], int]:
    """Fetch native external + internal transfers (e.g. ETH forwarder collectors)."""
    url = _alchemy_url(chain, api_key)
    ingested_at = datetime.now(timezone.utc)
    latest_block = int(_rpc(url, "eth_blockNumber", []), 16)
    start_hex = hex(max(0, from_block))
    end_hex = hex(latest_block)

    seen = set()
    rows = []
    hit_cap = False

    dir_map = (("in", "toAddress"), ("out", "fromAddress"))
    active_dirs = [pair for pair in dir_map if pair[0] in directions]
    for wallet in wallets:
        w = wallet.lower()
        for direction, addr_key in active_dirs:
            page_key = None
            pages = 0
            while pages < max_pages:
                pages += 1
                params = {
                    "fromBlock": start_hex,
                    "toBlock": end_hex,
                    addr_key: w,
                    "category": ["external", "internal"],
                    "withMetadata": True,
                    "excludeZeroValue": True,
                    "maxCount": "0x3e8",
                }
                if page_key:
                    params["pageKey"] = page_key
                res = _rpc(url, "alchemy_getAssetTransfers", [params]) or {}
                time.sleep(CALL_SLEEP_SEC)
                for tx in res.get("transfers", []):
                    amount = float(tx.get("value") or 0.0)
                    if amount <= 0:
                        continue
                    tx_hash = (tx.get("hash") or "").lower()
                    uid = (tx_hash, tx.get("uniqueId", ""), direction, w)
                    if uid in seen:
                        continue
                    seen.add(uid)
                    block_num = int(tx.get("blockNum", "0x0"), 16)
                    rows.append(
                        {
                            "project_id": project_id,
                            "project": project_id.title(),
                            "chain": chain,
                            "dataset": "transfers",
                            "source": "alchemy_native_internal",
                            "ingested_at": ingested_at,
                            "block_time": _parse_ts((tx.get("metadata") or {}).get("blockTimestamp")),
                            "slot": block_num,
                            "tx_id": tx_hash,
                            "monitored_wallet": w,
                            "direction": direction,
                            "from_owner": (tx.get("from") or "").lower(),
                            "to_owner": (tx.get("to") or "").lower(),
                            "token": "ETH",
                            "token_address": "native",
                            "amount": amount,
                            "amount_usd": 0.0,
                            "success": True,
                            "fee_lamports": None,
                        }
                    )
                page_key = res.get("pageKey")
                if not page_key:
                    break
            else:
                if page_key:
                    hit_cap = True

    if hit_cap and rows:
        return rows, max(int(r["slot"]) for r in rows)
    return rows, latest_block
