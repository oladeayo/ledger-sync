"""Public Celo RPC eth_getLogs collector for verified ERC-20 transfers."""

import time
from datetime import datetime, timezone

import requests

CELO_RPCS = [
    "https://forno.celo.org",
]
TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
CHUNK_SIZE = 2_000
MIN_USD_DUST = 0.01


def _rpc(method: str, params: list, retries: int = 3):
    payload = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    last_err = None
    for url in CELO_RPCS:
        for attempt in range(retries):
            try:
                resp = requests.post(url, json=payload, timeout=25)
                if resp.status_code in (429, 502, 503, 504) and attempt < retries - 1:
                    time.sleep(1.5 * (attempt + 1))
                    continue
                if resp.status_code == 400:
                    last_err = RuntimeError(f"Celo HTTP 400 on {method}")
                    break
                resp.raise_for_status()
                data = resp.json()
                if "error" in data:
                    last_err = RuntimeError(f"Celo RPC error {method}: {data['error']}")
                    break
                return data.get("result")
            except Exception as exc:
                last_err = exc
                time.sleep(1.0)
    if last_err:
        raise last_err
    return None


def _topic_addr(addr: str) -> str:
    return "0x" + addr.lower().replace("0x", "").zfill(64)


def _unpad_addr(topic: str) -> str:
    return "0x" + topic[-40:].lower()


def collect_celo_erc20(
    project_id: str,
    wallets: list[str],
    token_names: list[str],
    token_cfg: dict,
    from_block: int = 0,
    lookback_blocks: int = 20_000,
    directions: tuple[str, ...] = ("in", "out"),
    min_dust: float = MIN_USD_DUST,
    value_multiplier: float = 1.0,
    source_name: str = "celo_rpc_logs",
) -> tuple[list[dict], int]:
    latest = int(_rpc("eth_blockNumber", []), 16)
    start = from_block if from_block > 0 else max(0, latest - lookback_blocks)
    if start >= latest:
        return [], latest

    contracts = {}
    for name in token_names:
        info = token_cfg.get(name, {})
        addr = info.get("contracts", {}).get("celo")
        if addr:
            contracts[addr.lower()] = {
                "symbol": name,
                "decimals": int(info.get("decimals", 6)),
                "stablecoin": bool(info.get("stablecoin", True)),
            }
    if not contracts:
        return [], latest

    ingested_at = datetime.now(timezone.utc)
    block_ts_cache: dict[int, datetime] = {}
    seen = set()
    rows = []

    def get_block_time(bnum: int) -> datetime:
        if bnum not in block_ts_cache:
            blk = _rpc("eth_getBlockByNumber", [hex(bnum), False])
            ts = int(blk["timestamp"], 16) if blk else int(time.time())
            block_ts_cache[bnum] = datetime.fromtimestamp(ts, tz=timezone.utc)
        return block_ts_cache[bnum]

    contract_addrs = list(contracts.keys())
    for wallet in wallets:
        w = wallet.lower()
        t_addr = _topic_addr(w)
        for cur in range(start, latest + 1, CHUNK_SIZE):
            end = min(latest, cur + CHUNK_SIZE - 1)
            dir_specs = []
            if "in" in directions:
                dir_specs.append(("in", [TRANSFER_TOPIC, None, t_addr]))
            if "out" in directions:
                dir_specs.append(("out", [TRANSFER_TOPIC, t_addr, None]))
            for direction, topics in dir_specs:
                logs = _rpc(
                    "eth_getLogs",
                    [
                        {
                            "fromBlock": hex(cur),
                            "toBlock": hex(end),
                            "address": contract_addrs,
                            "topics": topics,
                        }
                    ],
                ) or []
                for log in logs:
                    caddr = log["address"].lower()
                    meta = contracts.get(caddr)
                    if not meta:
                        continue
                    raw_val = int(log["data"], 16) if log.get("data") not in (None, "0x") else 0
                    raw_amount = raw_val / (10 ** meta["decimals"])
                    if raw_amount <= min_dust:
                        continue
                    amount = raw_amount * value_multiplier
                    tx_hash = log["transactionHash"].lower()
                    log_idx = int(log["logIndex"], 16)
                    uid = (tx_hash, log_idx, direction, w)
                    if uid in seen:
                        continue
                    seen.add(uid)
                    bnum = int(log["blockNumber"], 16)
                    rows.append(
                        {
                            "project_id": project_id,
                            "project": project_id.title(),
                            "chain": "celo",
                            "dataset": "transfers",
                            "source": source_name,
                            "ingested_at": ingested_at,
                            "block_time": get_block_time(bnum),
                            "slot": bnum,
                            "tx_id": tx_hash,
                            "monitored_wallet": w,
                            "direction": direction,
                            "from_owner": _unpad_addr(log["topics"][1]),
                            "to_owner": _unpad_addr(log["topics"][2]),
                            "token": meta["symbol"],
                            "token_address": caddr,
                            "amount": amount,
                            "amount_usd": amount if meta["stablecoin"] else 0.0,
                            "success": True,
                            "fee_lamports": None,
                        }
                    )

    return rows, latest
