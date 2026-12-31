"""Fast offline smoke checks for ledger-sync configs and Python modules.

Run before pushing or deploying:
    python tests/smoke_check.py
"""

from __future__ import annotations

import json
import py_compile
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def check_python_syntax() -> None:
    files = sorted((ROOT / "src").glob("*.py"))
    assert files, "No Python files found under src/"
    for f in files:
        py_compile.compile(str(f), doraise=True)
    print(f"[OK] py_compile passed on {len(files)} files")


def check_configs() -> None:
    projects_path = ROOT / "config" / "projects.json"
    if not projects_path.exists():
        print("[SKIP] config/ not present in checkout (gitignored; lives in R2)")
        return

    projects = json.loads(projects_path.read_text(encoding="utf-8"))
    assert isinstance(projects, dict) and projects, "projects.json must be a non-empty object"
    required_project_keys = {"project_id", "name", "category", "visibility", "kind"}
    for key, cfg in projects.items():
        missing = required_project_keys - set(cfg.keys())
        assert not missing, f"projects.json[{key}] missing keys: {sorted(missing)}"
        m = cfg.get("methodology") or {}
        if "headline_metric" in m:
            assert m["headline_metric"] in ("inflow_usd", "outflow_usd", "retail_volume_usd"), (
                f"Unexpected headline_metric on {key}: {m['headline_metric']}"
            )
    print(f"[OK] projects.json valid ({len(projects)} sources)")

    stables = json.loads((ROOT / "config" / "stablecoins.json").read_text(encoding="utf-8"))
    assert isinstance(stables, list) and stables, "stablecoins.json must be a non-empty array"
    for i, s in enumerate(stables):
        for k in ("chain", "address", "token_name", "currency", "decimals"):
            assert k in s and s[k] not in (None, ""), f"stablecoins.json[{i}] missing {k}"
    print(f"[OK] stablecoins.json valid ({len(stables)} deployments)")

    for fname in ("evm_tokens.json", "solana_tokens.json", "tron_tokens.json"):
        p = ROOT / "config" / fname
        if p.exists():
            data = json.loads(p.read_text(encoding="utf-8"))
            assert isinstance(data, dict) and data, f"{fname} must be a non-empty object"
            print(f"[OK] {fname} valid ({len(data)} tokens)")


if __name__ == "__main__":
    try:
        check_python_syntax()
        check_configs()
        print("All smoke checks passed.")
    except Exception as exc:
        print(f"[FAIL] {exc}", file=sys.stderr)
        sys.exit(1)
