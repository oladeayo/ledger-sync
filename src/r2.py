"""Cloudflare R2 helpers for Parquet uploads and cursor state."""

import io
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.config import Config
from botocore.exceptions import ClientError

TRANSFER_SCHEMA = pa.schema(
    [
        ("project_id", pa.string()),
        ("project", pa.string()),
        ("chain", pa.string()),
        ("dataset", pa.string()),
        ("source", pa.string()),
        ("ingested_at", pa.timestamp("us", tz="UTC")),
        ("block_time", pa.timestamp("us", tz="UTC")),
        ("slot", pa.int64()),
        ("tx_id", pa.string()),
        ("monitored_wallet", pa.string()),
        ("direction", pa.string()),
        ("from_owner", pa.string()),
        ("to_owner", pa.string()),
        ("token", pa.string()),
        ("token_address", pa.string()),
        ("amount", pa.float64()),
        ("amount_usd", pa.float64()),
        ("success", pa.bool_()),
        ("fee_lamports", pa.int64()),
    ]
)


def load_env(env_path: Path | None = None) -> dict[str, str]:
    env = dict(os.environ)
    if env_path and env_path.exists():
        for line in env_path.read_text(encoding="utf-8").splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                k, v = line.split("=", 1)
                env.setdefault(k.strip(), v.strip())
    return env


def make_s3(env: dict[str, str]):
    return boto3.client(
        "s3",
        endpoint_url=env["R2_ENDPOINT"],
        aws_access_key_id=env["R2_ACCESS_KEY_ID"],
        aws_secret_access_key=env["R2_SECRET_ACCESS_KEY"],
        region_name="auto",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            max_pool_connections=32,
        ),
    )


def get_bucket(env: dict[str, str]) -> str:
    bucket = env.get("R2_BUCKET", "").strip()
    if not bucket:
        raise ValueError("R2_BUCKET environment variable is required")
    return bucket


def load_state(s3, bucket: str, state_key: str) -> dict:
    try:
        obj = s3.get_object(Bucket=bucket, Key=f"state/{state_key}.json")
        return json.loads(obj["Body"].read().decode("utf-8"))
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in ("NoSuchKey", "404"):
            return {}
        raise


def save_state(s3, bucket: str, state_key: str, state: dict) -> None:
    s3.put_object(
        Bucket=bucket,
        Key=f"state/{state_key}.json",
        Body=json.dumps(state, indent=2, sort_keys=True).encode("utf-8"),
        ContentType="application/json",
    )


def sync_config_from_r2(s3, bucket: str, config_dir: Path) -> int:
    """Download private config/*.json from R2 into local config_dir."""
    count = 0
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix="config/"):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if not key.endswith(".json"):
                continue
            rel = key[len("config/") :]
            dest = config_dir / rel
            dest.parent.mkdir(parents=True, exist_ok=True)
            s3.download_file(bucket, key, str(dest))
            count += 1
    return count


def push_config_to_r2(s3, bucket: str, config_dir: Path) -> int:
    """Upload local config/*.json files to R2 config/."""
    count = 0
    for p in sorted(config_dir.rglob("*.json")):
        rel = p.relative_to(config_dir).as_posix()
        s3.put_object(
            Bucket=bucket,
            Key=f"config/{rel}",
            Body=p.read_bytes(),
            ContentType="application/json",
        )
        count += 1
    return count


def upload_transfers_parquet(
    s3,
    bucket: str,
    project_id: str,
    chain: str,
    rows: list[dict],
    run_tag: str | None = None,
) -> str | None:
    """Write transfer rows as an immutable Parquet part file in R2 curated/."""
    if not rows:
        return None
    now = datetime.now(timezone.utc)
    tag = run_tag or now.strftime("%Y%m%dT%H%M%SZ")
    day_prefix = now.strftime("year=%Y/month=%m/day=%d")
    family = "solana" if chain == "solana" else ("tron" if chain == "tron" else "evm")
    key = f"curated/{family}/{project_id}/transfers/chain={chain}/{day_prefix}/part-{tag}.parquet"

    table = pa.Table.from_pylist(rows, schema=TRANSFER_SCHEMA)
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=buf.getvalue(),
        ContentType="application/octet-stream",
    )
    return key
