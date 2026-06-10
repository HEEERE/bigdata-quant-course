from __future__ import annotations

import hashlib
import json
import os
import subprocess
from pathlib import Path
from typing import Iterable

from .ids import now_ts


def stable_row_hash(row: dict) -> str:
    payload = json.dumps(row, ensure_ascii=False, sort_keys=True, default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def add_audit_columns(df, *, source_system: str, source_endpoint: str, ingest_date: str, ingest_batch_id: str):
    df = df.copy()
    base_records = df.to_dict(orient="records")
    df["source_system"] = source_system
    df["source_endpoint"] = source_endpoint
    df["ingest_date"] = ingest_date
    df["ingest_batch_id"] = ingest_batch_id
    df["ingest_ts"] = now_ts().isoformat()
    df["raw_payload_hash"] = [stable_row_hash(record) for record in base_records]
    return df


def write_raw_parquet(
    df,
    *,
    table_name: str,
    ingest_date: str,
    ingest_batch_id: str,
    hdfs_root: str = "/quant/v1",
    local_staging_root: str = "data/staging",
    write_hdfs: bool = True,
) -> Path:
    if df.empty:
        raise ValueError(f"refuse to write empty raw table: {table_name}")

    safe_table = table_name.replace("raw.", "")
    local_dir = Path(local_staging_root) / "raw" / safe_table / f"ingest_date={ingest_date}"
    local_dir.mkdir(parents=True, exist_ok=True)
    local_file = local_dir / f"{ingest_batch_id}.parquet"
    if local_file.exists():
        raise FileExistsError(f"raw append-only violation: local batch already exists: {local_file}")

    df.to_parquet(local_file, index=False)

    if write_hdfs:
        hdfs_dir = f"{hdfs_root}/raw/{safe_table}/ingest_date={ingest_date}"
        hdfs_file = f"{hdfs_dir}/{local_file.name}"
        subprocess.run(["hdfs", "dfs", "-mkdir", "-p", hdfs_dir], check=True)
        exists = subprocess.run(["hdfs", "dfs", "-test", "-e", hdfs_file], check=False)
        if exists.returncode == 0:
            raise FileExistsError(f"raw append-only violation: HDFS batch already exists: {hdfs_file}")
        subprocess.run(["hdfs", "dfs", "-put", str(local_file), hdfs_file], check=True)

    return local_file


def assert_columns(df, required: Iterable[str], context: str) -> None:
    missing = [col for col in required if col not in df.columns]
    if missing:
        raise ValueError(f"{context} missing required columns: {missing}; available={list(df.columns)}")
