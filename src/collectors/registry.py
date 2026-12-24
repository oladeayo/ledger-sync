"""Pluggable collector registry.

To add a new collector type:
    1. Create a module under src/collectors/.
    2. Decorate your runner with @register_collector("my_kind").
    3. Reference `"kind": "my_kind"` in config/projects.json.

No edits to src/run.py are required.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Callable

from .celo_collector import collect_celo_erc20
from .evm_collector import collect_evm_erc20, collect_evm_native_internal
from .solana_collector import collect_solana_spl
from .tron_collector import collect_tron_trc20

log = logging.getLogger("ledger-sync.registry")


@dataclass
class CollectResult:
    chain: str
    rows: list[dict]
    next_state: dict
    state_key: str


@dataclass
class CollectContext:
    project_key: str
    project_id: str
    cfg: dict
    wallets: list[str]
    evm_tokens: dict
    solana_tokens: dict
    tron_tokens: dict
    api_key: str
    trongrid_api_key: str
    state: dict
    chain: str | None = None
    full_backfill: bool = False


CollectorFn = Callable[[CollectContext], CollectResult]
REGISTRY: dict[str, CollectorFn] = {}


def register_collector(kind: str) -> Callable[[CollectorFn], CollectorFn]:
    def decorator(fn: CollectorFn) -> CollectorFn:
        if kind in REGISTRY:
            raise ValueError(f"Collector kind already registered: {kind}")
        REGISTRY[kind] = fn
        return fn

    return decorator


def get_collector(kind: str) -> CollectorFn:
    if kind not in REGISTRY:
        available = ", ".join(sorted(REGISTRY))
        raise KeyError(f"Unknown collector kind '{kind}'. Registered: {available}")
    return REGISTRY[kind]


@register_collector("evm")
def _run_evm(ctx: CollectContext) -> CollectResult:
    chain = ctx.chain or ""
    from_block = 0 if ctx.full_backfill else int(ctx.state.get("last_block", 0))
    if from_block > 0:
        from_block += 1

    if chain == "celo" and not ctx.api_key:
        rows, latest_block = collect_celo_erc20(
            project_id=ctx.project_id,
            wallets=ctx.wallets,
            token_names=ctx.cfg.get("tokens", ["USDC", "USDT"]),
            token_cfg=ctx.evm_tokens,
            from_block=from_block,
        )
    else:
        rows, latest_block = collect_evm_erc20(
            project_id=ctx.project_id,
            chain=chain,
            wallets=ctx.wallets,
            token_names=ctx.cfg.get("tokens", ["USDC", "USDT"]),
            token_cfg=ctx.evm_tokens,
            api_key=ctx.api_key,
            from_block=from_block,
        )

    return CollectResult(
        chain=chain,
        rows=rows,
        next_state={"last_block": latest_block},
        state_key=f"{ctx.project_key}/{chain}",
    )


@register_collector("evm_fee_scaled")
def _run_evm_fee_scaled(ctx: CollectContext) -> CollectResult:
    """Track fee-recipient inflows and scale by 1 / fee_bps to derive swap volume."""
    chain = ctx.chain or ""
    from_block = 0 if ctx.full_backfill else int(ctx.state.get("last_block", 0))
    if from_block > 0:
        from_block += 1

    net_bps = ctx.cfg.get("network_fee_bps", {})
    fee_bps = float(net_bps.get(chain, ctx.cfg.get("fee_bps", 2.0)))
    if fee_bps <= 0:
        raise ValueError(f"Invalid fee_bps={fee_bps} for {ctx.project_key}/{chain}")
    multiplier = 10_000.0 / fee_bps

    if chain == "celo" and not ctx.api_key:
        rows, latest_block = collect_celo_erc20(
            project_id=ctx.project_id,
            wallets=ctx.wallets,
            token_names=ctx.cfg.get("tokens", ["USDC", "USDT"]),
            token_cfg=ctx.evm_tokens,
            from_block=from_block,
            directions=("in",),
            min_dust=0.0,
            value_multiplier=multiplier,
            source_name="celo_fee_scaled",
        )
    else:
        rows, latest_block = collect_evm_erc20(
            project_id=ctx.project_id,
            chain=chain,
            wallets=ctx.wallets,
            token_names=ctx.cfg.get("tokens", ["USDC", "USDT"]),
            token_cfg=ctx.evm_tokens,
            api_key=ctx.api_key,
            from_block=from_block,
            directions=("in",),
            min_dust=0.0,
            value_multiplier=multiplier,
            source_name="evm_fee_scaled",
        )

    return CollectResult(
        chain=chain,
        rows=rows,
        next_state={"last_block": latest_block},
        state_key=f"{ctx.project_key}/{chain}",
    )


@register_collector("evm_native_internal")
def _run_evm_internal(ctx: CollectContext) -> CollectResult:
    chain = ctx.chain or "ethereum"
    from_block = 0 if ctx.full_backfill else int(ctx.state.get("last_block", 0))
    if from_block > 0:
        from_block += 1

    rows, latest_block = collect_evm_native_internal(
        project_id=ctx.project_id,
        chain=chain,
        wallets=ctx.wallets,
        api_key=ctx.api_key,
        from_block=from_block,
    )
    return CollectResult(
        chain=chain,
        rows=rows,
        next_state={"last_block": latest_block},
        state_key=f"{ctx.project_key}/{chain}",
    )


@register_collector("solana")
def _run_solana(ctx: CollectContext) -> CollectResult:
    last_sigs = {} if ctx.full_backfill else dict(ctx.state.get("last_sigs", {}))
    rows, new_cursors = collect_solana_spl(
        project_id=ctx.project_id,
        wallets=ctx.wallets,
        token_names=ctx.cfg.get("tokens", ["USDC", "USDT"]),
        token_cfg=ctx.solana_tokens,
        api_key=ctx.api_key or None,
        last_sigs=last_sigs,
    )
    return CollectResult(
        chain="solana",
        rows=rows,
        next_state={"last_sigs": new_cursors},
        state_key=f"{ctx.project_key}/solana",
    )


@register_collector("tron")
def _run_tron(ctx: CollectContext) -> CollectResult:
    min_ts = 0 if ctx.full_backfill else int(ctx.state.get("last_timestamp_ms", 0))
    if min_ts > 0:
        min_ts += 1
    rows, max_ts = collect_tron_trc20(
        project_id=ctx.project_id,
        wallets=ctx.wallets,
        token_names=ctx.cfg.get("tokens", ["USDT", "USDC"]),
        token_cfg=ctx.tron_tokens,
        api_key=ctx.trongrid_api_key or None,
        min_timestamp_ms=min_ts,
    )
    return CollectResult(
        chain="tron",
        rows=rows,
        next_state={"last_timestamp_ms": max_ts},
        state_key=f"{ctx.project_key}/tron",
    )


@register_collector("custom_events")
def _run_custom_events(ctx: CollectContext) -> CollectResult:
    log.info(
        "[%s] custom_events collector is a placeholder; plug in event decoder to enable.",
        ctx.project_key,
    )
    return CollectResult(
        chain=ctx.chain or "base",
        rows=[],
        next_state=ctx.state,
        state_key=f"{ctx.project_key}/{ctx.chain or 'base'}",
    )
