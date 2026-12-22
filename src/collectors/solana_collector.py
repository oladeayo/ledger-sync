"""Batched Solana SPL collector using Alchemy Solana RPC (or public fallback)."""

import time
from datetime import datetime, timezone

import requests

PUBLIC_SOL_RPC = "https://api.mainnet-beta.solana.com"
# Keep steady-state throughput under Alchemy free tier (300 CU/s).
# Solana getTransaction costs ~40 CU each -> 5 * 40 = 200 CU/batch; 0.70s spacing caps at ~285 CU/s.
BATCH_SIZE = 5
BATCH_SLEEP_SEC = 0.70
SIG_SLEEP_SEC = 0.20
MIN_USD_DUST = 0.01


def _sol_url(api_key: str | None) -> str:
    if api_key:
        return f"https://solana-mainnet.g.alchemy.com/v2/{api_key}"
    return PUBLIC_SOL_RPC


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
            raise RuntimeError(f"Solana RPC error {method}: {data['error']}")
        return data.get("result")
    return None


def _batch_get_transactions(url: str, sigs: list[str], retries: int = 6) -> list[dict | None]:
    payload = [
        {
            "jsonrpc": "2.0",
            "id": i,
            "method": "getTransaction",
            "params": [sig, {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 0}],
        }
        for i, sig in enumerate(sigs)
    ]
    for attempt in range(retries):
        resp = requests.post(url, json=payload, timeout=45)
        if resp.status_code == 429 and attempt < retries - 1:
            time.sleep(2.5 * (attempt + 1))
            continue
        resp.raise_for_status()
        data = resp.json()
        if isinstance(data, dict):
            return [data.get("result")]
        by_id = {item.get("id"): item.get("result") for item in data if isinstance(item, dict)}
        return [by_id.get(i) for i in range(len(sigs))]
    return [None] * len(sigs)


def _fetch_new_signatures(url: str, wallet: str, until_sig: str | None, max_sigs: int = 1000) -> list[dict]:
    collected = []
    before = None
    while len(collected) < max_sigs:
        opts: dict = {"limit": min(1000, max_sigs - len(collected))}
        if before:
            opts["before"] = before
        if until_sig:
            opts["until"] = until_sig
        page = _rpc(url, "getSignaturesForAddress", [wallet, opts]) or []
        if not page:
            break
        collected.extend(page)
        if len(page) < opts["limit"]:
            break
        before = page[-1]["signature"]
    return collected


def collect_solana_spl(
    project_id: str,
    wallets: list[str],
    token_names: list[str],
    token_cfg: dict,
    api_key: str | None = None,
    last_sigs: dict[str, str] | None = None,
    max_sigs_per_wallet: int = 1000,
) -> tuple[list[dict], dict[str, str]]:
    """Fetch SPL stablecoin transfers, skipping failed txs and dust spam."""
    url = _sol_url(api_key)
    mint_map = {
        token_cfg[name]["mint"]: name
        for name in token_names
        if name in token_cfg
    }
    if not mint_map:
        return [], dict(last_sigs or {})

    new_cursors = dict(last_sigs or {})
    ingested_at = datetime.now(timezone.utc)
    rows = []

    for wallet in wallets:
        try:
            sigs = _fetch_new_signatures(
                url, wallet, new_cursors.get(wallet), max_sigs=max_sigs_per_wallet
            )
            time.sleep(SIG_SLEEP_SEC)
        except Exception:
            time.sleep(1.5)
            continue
        if not sigs:
            continue
        # Advance cursor to newest signature (even if failed/dust)
        new_cursors[wallet] = sigs[0]["signature"]
        # Filter out failed transactions before calling getTransaction
        ok_sigs = [s for s in sigs if s.get("err") is None]
        if not ok_sigs:
            continue

        for start in range(0, len(ok_sigs), BATCH_SIZE):
            chunk = ok_sigs[start : start + BATCH_SIZE]
            try:
                txs = _batch_get_transactions(url, [s["signature"] for s in chunk])
            except Exception:
                time.sleep(2.0)
                continue
            time.sleep(BATCH_SLEEP_SEC)
            for sig_info, tx in zip(chunk, txs):
                if not tx:
                    continue
                meta = tx.get("meta") or {}
                pre: dict[tuple[str, str], float] = {}
                post: dict[tuple[str, str], float] = {}
                for tb in meta.get("preTokenBalances") or []:
                    m = tb.get("mint")
                    o = tb.get("owner")
                    if m in mint_map and o:
                        pre[(o, m)] = float((tb.get("uiTokenAmount") or {}).get("uiAmount") or 0.0)
                for tb in meta.get("postTokenBalances") or []:
                    m = tb.get("mint")
                    o = tb.get("owner")
                    if m in mint_map and o:
                        post[(o, m)] = float((tb.get("uiTokenAmount") or {}).get("uiAmount") or 0.0)

                keys = set(pre) | set(post)
                wallet_deltas = {}
                other_deltas: dict[str, list[tuple[str, float]]] = {}
                for owner, mint in keys:
                    delta = round(post.get((owner, mint), 0.0) - pre.get((owner, mint), 0.0), 6)
                    if abs(delta) <= MIN_USD_DUST:
                        continue
                    if owner == wallet:
                        wallet_deltas[mint] = delta
                    else:
                        other_deltas.setdefault(mint, []).append((owner, delta))

                if not wallet_deltas:
                    continue
                bt = sig_info.get("blockTime")
                btime = (
                    datetime.fromtimestamp(bt, tz=timezone.utc)
                    if bt
                    else ingested_at
                )
                slot = int(sig_info.get("slot") or 0)
                tx_hash = sig_info["signature"]
                for mint, delta in wallet_deltas.items():
                    direction = "in" if delta > 0 else "out"
                    amount = abs(delta)
                    cp = ""
                    for owner, od in other_deltas.get(mint, []):
                        if (delta > 0 and od < 0) or (delta < 0 and od > 0):
                            cp = owner
                            break
                    rows.append(
                        {
                            "project_id": project_id,
                            "project": project_id.title(),
                            "chain": "solana",
                            "dataset": "transfers",
                            "source": "solana_wallet_monitor",
                            "ingested_at": ingested_at,
                            "block_time": btime,
                            "slot": slot,
                            "tx_id": tx_hash,
                            "monitored_wallet": wallet,
                            "direction": direction,
                            "from_owner": cp if direction == "in" else wallet,
                            "to_owner": wallet if direction == "in" else cp,
                            "token": mint_map[mint],
                            "token_address": mint,
                            "amount": amount,
                            "amount_usd": amount,
                            "success": True,
                            "fee_lamports": meta.get("fee"),
                        }
                    )

    return rows, new_cursors
