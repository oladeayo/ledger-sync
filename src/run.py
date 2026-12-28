"""CLI entrypoint for ledger-sync.

Examples:
    python -m src.run list
    python -m src.run validate
    python -m src.run status
    python -m src.run collect --project <source_key> --dry-run
    python -m src.run collect --project <source_key> --full-backfill
    python -m src.run build
"""

from __future__ import annotations

import argparse
import json
import logging
import time
from pathlib import Path

from .build_snapshots import build_snapshots
from .collect_markets import collect_markets
from .collect_global_stablecoins import collect_global_stablecoins
from .collect_stablecoins import collect_stablecoins
from .collect_wallet_nonces import collect_wallet_nonces
from .collectors.registry import REGISTRY, CollectContext, get_collector
from .r2 import (
    get_bucket,
    load_env,
    load_state,
    make_s3,
    push_config_to_r2,
    save_state,
    sync_config_from_r2,
    upload_transfers_parquet,
)

ROOT = Path(__file__).resolve().parent.parent
log = logging.getLogger("ledger-sync")


def _setup_logging(verbose: bool) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%H:%M:%S",
    )


def _load_json(path: Path) -> dict | list:
    return json.loads(path.read_text(encoding="utf-8"))


def _wallets_for(cfg: dict, chain: str | None = None) -> list[str]:
    if chain and "network_wallets" in cfg:
        return list(cfg["network_wallets"].get(chain, []))
    wfile = cfg.get("wallets_file")
    if wfile:
        return list(_load_json(ROOT / wfile))
    return []


def cmd_list() -> None:
    projects = _load_json(ROOT / "config" / "projects.json")
    print(f"Registered collectors: {', '.join(sorted(REGISTRY))}\n")
    print(f"{'KEY':20s} {'PROJECT':12s} {'VIS':8s} {'KIND':20s} {'NETWORKS / WALLETS'}")
    print("-" * 92)
    for key, cfg in sorted(projects.items()):
        nets = ",".join(cfg.get("networks", [cfg["kind"]]))
        wcount = (
            sum(len(v) for v in cfg["network_wallets"].values())
            if "network_wallets" in cfg
            else len(_wallets_for(cfg))
        )
        print(
            f"{key:20s} {cfg['project_id']:12s} {cfg.get('visibility', 'public'):8s} "
            f"{cfg['kind']:20s} {nets} ({wcount} wallets)"
        )


def cmd_validate() -> None:
    projects = _load_json(ROOT / "config" / "projects.json")
    evm_tokens = _load_json(ROOT / "config" / "evm_tokens.json")
    sol_tokens = _load_json(ROOT / "config" / "solana_tokens.json")
    tron_tokens = _load_json(ROOT / "config" / "tron_tokens.json")
    errors = []

    for key, cfg in projects.items():
        for req in ("project_id", "kind"):
            if req not in cfg:
                errors.append(f"{key}: missing '{req}'")
        if cfg.get("visibility", "public") not in ("public", "private"):
            errors.append(f"{key}: invalid visibility '{cfg.get('visibility')}'")
        if cfg.get("kind") not in REGISTRY:
            errors.append(f"{key}: unknown collector kind '{cfg.get('kind')}'")
        wfile = cfg.get("wallets_file")
        if wfile:
            wp = ROOT / wfile
            if not wp.exists():
                errors.append(f"{key}: missing wallets_file '{wfile}'")
            else:
                wallets = _load_json(wp)
                if len(wallets) != len({w.lower() for w in wallets}):
                    errors.append(f"{key}: duplicate wallets inside '{wfile}'")
        if cfg.get("kind") in ("evm", "evm_fee_scaled"):
            for t in cfg.get("tokens", []):
                if t not in evm_tokens:
                    errors.append(f"{key}: unknown EVM token '{t}'")
        if cfg.get("kind") == "solana":
            for t in cfg.get("tokens", []):
                if t not in sol_tokens:
                    errors.append(f"{key}: unknown Solana token '{t}'")
        if cfg.get("kind") == "tron":
            for t in cfg.get("tokens", []):
                if t not in tron_tokens:
                    errors.append(f"{key}: unknown Tron token '{t}'")

    if errors:
        for e in errors:
            log.error("VALIDATION ERROR: %s", e)
        raise SystemExit(1)
    print(f"OK: validated {len(projects)} project configs, {len(evm_tokens)} EVM tokens, {len(sol_tokens)} Solana tokens.")


def cmd_status() -> None:
    env = load_env(ROOT / ".env")
    bucket = get_bucket(env)
    s3 = make_s3(env)
    projects = _load_json(ROOT / "config" / "projects.json")

    print(f"R2 bucket: {bucket}\n")
    print(f"{'KEY':20s} {'CHAIN':10s} {'VIS':8s} {'CURSOR'}")
    print("-" * 78)
    for key, cfg in sorted(projects.items()):
        chains = (
            ["solana"]
            if cfg["kind"] == "solana"
            else (["tron"] if cfg["kind"] == "tron" else cfg.get("networks", []))
        )
        vis = cfg.get("visibility", "public")
        for chain in chains:
            st = load_state(s3, bucket, f"{key}/{chain}")
            if "last_block" in st:
                cursor = f"block={st['last_block']:,}"
            elif "last_sigs" in st:
                cursor = f"sigs={len(st['last_sigs'])} wallets"
            elif "last_timestamp_ms" in st:
                cursor = f"ts_ms={st['last_timestamp_ms']}"
            else:
                cursor = "(none)"
            print(f"{key:20s} {chain:10s} {vis:8s} {cursor}")


def cmd_collect(
    project_key: str,
    chain_filter: str | None = None,
    full_backfill: bool = False,
    dry_run: bool = False,
) -> None:
    env = load_env(ROOT / ".env")
    bucket = get_bucket(env)
    api_key = env.get("ALCHEMY_API_KEY", "")
    trongrid_api_key = env.get("TRONGRID_API_KEY", "")
    s3 = None if dry_run else make_s3(env)

    projects = _load_json(ROOT / "config" / "projects.json")
    if project_key not in projects:
        raise SystemExit(f"Unknown project key '{project_key}'. Run `python -m src.run list`.")

    cfg = projects[project_key]
    kind = cfg["kind"]
    collector = get_collector(kind)
    evm_tokens = _load_json(ROOT / "config" / "evm_tokens.json")
    sol_tokens = _load_json(ROOT / "config" / "solana_tokens.json")
    tron_tokens = _load_json(ROOT / "config" / "tron_tokens.json")

    targets = (
        [None]
        if kind in ("solana", "tron")
        else ([chain_filter] if chain_filter else cfg.get("networks", []))
    )
    total_rows = 0

    for chain in targets:
        wallets = _wallets_for(cfg, chain)
        if not wallets and kind != "custom_events":
            log.warning("[%s:%s] no wallets configured, skipping", project_key, chain or kind)
            continue

        state_key = f"{project_key}/{chain or kind}"
        state = {} if (full_backfill or dry_run or s3 is None) else load_state(s3, bucket, state_key)
        ctx = CollectContext(
            project_key=project_key,
            project_id=cfg["project_id"],
            cfg=cfg,
            wallets=wallets,
            evm_tokens=evm_tokens,
            solana_tokens=sol_tokens,
            tron_tokens=tron_tokens,
            api_key=api_key,
            trongrid_api_key=trongrid_api_key,
            state=state,
            chain=chain,
            full_backfill=full_backfill,
        )

        t0 = time.time()
        try:
            result = collector(ctx)
        except Exception as exc:
            log.error(
                "chain=%s failed (%s)",
                chain or kind,
                type(exc).__name__,
            )
            continue
        elapsed = time.time() - t0
        total_rows += len(result.rows)

        if dry_run:
            vol = sum(r["amount_usd"] for r in result.rows)
            log.info(
                "[DRY-RUN %s:%s] rows=%d vol_usd=$%s time=%.1fs next_state=%s",
                project_key,
                result.chain,
                len(result.rows),
                f"{vol:,.2f}",
                elapsed,
                list(result.next_state.keys()),
            )
            for sample in result.rows[:3]:
                log.info("  sample: %s", sample)
            continue

        key = upload_transfers_parquet(s3, bucket, cfg["project_id"], result.chain, result.rows)
        save_state(s3, bucket, result.state_key, result.next_state)
        mask_logs = env.get("CI", "").lower() == "true"
        if mask_logs:
            log.info("chain=%s rows=%d time=%.1fs uploaded=%s", result.chain, len(result.rows), elapsed, bool(key))
        else:
            log.info(
                "[%s:%s] rows=%d time=%.1fs uploaded=%s",
                project_key,
                result.chain,
                len(result.rows),
                elapsed,
                key or "(no new rows)",
            )

    if env.get("CI", "").lower() == "true":
        log.info("source complete — total rows=%d", total_rows)
    else:
        log.info("[%s] complete — total rows=%d", project_key, total_rows)


def cmd_push_config() -> None:
    env = load_env(ROOT / ".env")
    bucket = get_bucket(env)
    s3 = make_s3(env)
    n = push_config_to_r2(s3, bucket, ROOT / "config")
    log.info("Uploaded %d config files to R2 config/", n)


def cmd_collect_kind(kind: str, full_backfill: bool = False, sync_config: bool = False) -> None:
    env = load_env(ROOT / ".env")
    bucket = get_bucket(env)
    s3 = make_s3(env)
    if sync_config:
        n = sync_config_from_r2(s3, bucket, ROOT / "config")
        log.info("Synced %d config files from R2", n)

    projects = _load_json(ROOT / "config" / "projects.json")
    kinds = ("evm", "evm_native_internal", "evm_fee_scaled") if kind == "evm" else (kind,)
    keys = [k for k, cfg in sorted(projects.items()) if cfg.get("kind") in kinds]
    log.info("Running %d sources for kind=%s", len(keys), kind)
    failures = 0
    for idx, key in enumerate(keys, 1):
        try:
            cmd_collect(key, full_backfill=full_backfill)
        except Exception as exc:
            failures += 1
            log.error("source %d/%d failed (%s)", idx, len(keys), type(exc).__name__)
    if failures:
        raise SystemExit(1)


def main() -> None:
    parser = argparse.ArgumentParser(prog="ledger-sync")
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable debug logging")
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("list", help="List configured projects and registered collectors")
    sub.add_parser("validate", help="Validate project, token, and wallet config files")
    sub.add_parser("status", help="Show R2 cursor status for all projects")
    sub.add_parser("push-config", help="Upload local config/ files to private R2 config/")

    p_ck = sub.add_parser("collect-kind", help="Run all sources matching a collector kind")
    p_ck.add_argument("--kind", required=True, choices=["evm", "solana", "tron"])
    p_ck.add_argument("--full-backfill", action="store_true")
    p_ck.add_argument("--sync-config", action="store_true", help="Pull config/ from R2 first")

    p_col = sub.add_parser("collect", help="Run collector for a project key")
    p_col.add_argument("--project", required=True, help="Key in config/projects.json")
    p_col.add_argument("--chain", default=None, help="Optional single EVM chain filter")
    p_col.add_argument("--full-backfill", action="store_true", help="Ignore R2 cursor state")
    p_col.add_argument("--dry-run", action="store_true", help="Fetch and inspect without uploading")

    p_bld = sub.add_parser("build", help="Build public and private JSON snapshots")
    p_bld.add_argument("--skip-sync", action="store_true", help="Use local Parquet cache only")
    p_bld.add_argument("--no-upload", action="store_true", help="Build locally without uploading")
    p_bld.add_argument("--sync-config", action="store_true", help="Pull config/ from R2 first")

    p_mkt = sub.add_parser("markets", help="Fetch prediction-market catalogs into R2 public JSON")
    p_mkt.add_argument("--sync-config", action="store_true", help="Pull config/ from R2 first")
    p_mkt.add_argument("--no-upload", action="store_true", help="Fetch locally without uploading")

    p_stb = sub.add_parser("stablecoins", help="Fetch regional stablecoin supply and market cap into R2")
    p_stb.add_argument("--sync-config", action="store_true", help="Pull config/ from R2 first")
    p_stb.add_argument("--no-upload", action="store_true", help="Fetch locally without uploading")

    p_gstb = sub.add_parser("global-stablecoins", help="Fetch global non-USD local stablecoin metrics into R2")
    p_gstb.add_argument("--sync-config", action="store_true", help="Pull config/ from R2 first")
    p_gstb.add_argument("--no-upload", action="store_true", help="Fetch locally without uploading")

    p_non = sub.add_parser("nonces", help="Track daily EVM wallet outbound nonces into R2")
    p_non.add_argument("--sync-config", action="store_true", help="Pull config/ from R2 first")
    p_non.add_argument("--no-upload", action="store_true", help="Fetch locally without uploading")

    args = parser.parse_args()
    _setup_logging(args.verbose)

    if args.cmd == "list":
        cmd_list()
    elif args.cmd == "validate":
        cmd_validate()
    elif args.cmd == "status":
        cmd_status()
    elif args.cmd == "push-config":
        cmd_push_config()
    elif args.cmd == "collect-kind":
        cmd_collect_kind(args.kind, full_backfill=args.full_backfill, sync_config=args.sync_config)
    elif args.cmd == "collect":
        cmd_collect(
            args.project,
            chain_filter=args.chain,
            full_backfill=args.full_backfill,
            dry_run=args.dry_run,
        )
    elif args.cmd == "build":
        build_snapshots(
            skip_sync=args.skip_sync,
            upload=not args.no_upload,
            sync_config=args.sync_config,
        )
    elif args.cmd == "markets":
        collect_markets(
            sync_config=args.sync_config,
            upload=not args.no_upload,
        )
    elif args.cmd == "stablecoins":
        collect_stablecoins(
            sync_config=args.sync_config,
            upload=not args.no_upload,
        )
    elif args.cmd == "global-stablecoins":
        collect_global_stablecoins(
            sync_config=args.sync_config,
            upload=not args.no_upload,
        )
    elif args.cmd == "nonces":
        collect_wallet_nonces(
            sync_config=args.sync_config,
            upload=not args.no_upload,
        )


if __name__ == "__main__":
    main()
