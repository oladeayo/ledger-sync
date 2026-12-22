# ledger-sync

Lightweight transfer collector, Parquet data lake sync, snapshot builder, and edge API worker.

## Architecture

- **Collectors (`src/collectors/`)**: Pull ERC-20, SPL, and TRC-20 transfers into immutable Parquet chunks in R2 (`curated/`).
- **State (`src/r2.py`)**: Per-source/chain cursors stored directly in R2 (`state/`). Nothing is committed back to git.
- **Snapshots (`src/build_snapshots.py`)**: DuckDB dedup + internal-transfer filter that exports:
  - `public/products/<id>.json` and `public/overview.json` for `visibility: "public"` entries.
  - `private/products/<id>.json` for `visibility: "private"` entries (still collected, never exposed publicly).
- **Edge API (`worker/index.js`)**: Cloudflare Worker serving `public/*` with edge caching (`max-age=300`) and gating `private/*` behind `PRIVATE_API_KEY`.

## Required GitHub Secrets

- `R2_ENDPOINT`
- `R2_ACCESS_KEY_ID`
- `R2_SECRET_ACCESS_KEY`
- `R2_BUCKET`
- `ALCHEMY_API_KEY`

Optional:
- `TRONGRID_API_KEY` (higher Tron rate limits)
- `PRIVATE_API_KEY` (Worker secret for `private/*` routes)

## Quick Start

```bash
pip install -r requirements.txt

# List configured sources & collectors
python -m src.run list

# Validate all configs and token allowlists
python -m src.run validate

# Collect incremental updates for one source
python -m src.run collect --project <source_key>

# Dry-run without uploading or advancing cursor
python -m src.run collect --project <source_key> --dry-run

# Build & upload public + private JSON snapshots
python -m src.run build
```

## Switching Visibility

Edit `config/projects.json` and change `"visibility"` from `"public"` to `"private"` (or vice versa), then run `python -m src.run build`. Collection continues uninterrupted either way.
