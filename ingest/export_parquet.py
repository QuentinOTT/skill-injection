"""Export d'un lot de staging Oracle en Parquet (Snappy) partitionné sur MinIO (TP 2 Partie 3)."""

from __future__ import annotations

import csv
import io
import json
import logging
import os
import re
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv

from ingest.db import get_connection

logger = logging.getLogger(__name__)

_TABLE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
REQUIRED_S3_VARS = ("S3_ENDPOINT", "S3_ACCESS_KEY", "S3_SECRET_KEY", "S3_BUCKET")


def load_s3_config(env_path: Path | None = None) -> dict[str, str]:
    """Charge la configuration MinIO / S3 depuis .env."""
    dotenv_file = env_path or Path(__file__).resolve().parent.parent / ".env"
    load_dotenv(dotenv_path=dotenv_file)

    missing = [var for var in REQUIRED_S3_VARS if not os.environ.get(var)]
    if missing:
        raise ValueError(f"Variables S3/MinIO manquantes dans .env : {', '.join(missing)}")

    return {
        "endpoint_url": os.environ["S3_ENDPOINT"].strip(),
        "access_key": os.environ["S3_ACCESS_KEY"].strip(),
        "secret_key": os.environ["S3_SECRET_KEY"].strip(),
        "bucket": os.environ["S3_BUCKET"].strip(),
    }


def fetch_staging_day(conn: Any, table: str, target_date: str) -> list[dict[str, Any]]:
    """Lit les lignes de staging ingérées à une date donnée (YYYY-MM-DD, UTC)."""
    if not _TABLE_RE.match(table):
        raise ValueError(f"Nom de table invalide : {table!r}")

    sql = (
        f"SELECT id, source, endpoint, external_id, ingested_at, run_id, payload, payload_hash "
        f"FROM {table} "
        "WHERE TRUNC(ingested_at AT TIME ZONE 'UTC') = TO_DATE(:1, 'YYYY-MM-DD') "
        "ORDER BY id"
    )
    records: list[dict[str, Any]] = []
    with conn.cursor() as cur:
        cur.execute(sql, [target_date])
        for row in cur.fetchall():
            row_id, source, endpoint, external_id, ingested_at, run_id, payload, payload_hash = row
            if isinstance(payload, (dict, list)):
                payload_text = json.dumps(
                    payload,
                    sort_keys=True,
                    ensure_ascii=False,
                    default=lambda obj: float(obj) if hasattr(obj, "as_tuple") else str(obj),
                )
            else:
                payload_text = str(payload)
            records.append(
                {
                    "id": int(row_id),
                    "source": str(source),
                    "endpoint": str(endpoint),
                    "external_id": str(external_id),
                    "ingested_at": ingested_at.isoformat() if isinstance(ingested_at, datetime) else str(ingested_at),
                    "run_id": str(run_id),
                    "payload": payload_text,
                    "payload_hash": str(payload_hash),
                }
            )
    return records


def records_to_parquet_bytes(records: list[dict[str, Any]]) -> bytes:
    """Sérialise une liste de dicts en Parquet compressé Snappy."""
    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("source", pa.string()),
            ("endpoint", pa.string()),
            ("external_id", pa.string()),
            ("ingested_at", pa.string()),
            ("run_id", pa.string()),
            ("payload", pa.string()),
            ("payload_hash", pa.string()),
        ]
    )
    table = pa.Table.from_pylist(records, schema=schema)
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    return buf.getvalue()


def records_to_csv_bytes(records: list[dict[str, Any]]) -> bytes:
    """Sérialise les mêmes lignes en CSV pour comparer la taille."""
    buf = io.StringIO()
    fieldnames = ["id", "source", "endpoint", "external_id", "ingested_at", "run_id", "payload", "payload_hash"]
    writer = csv.DictWriter(buf, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(records)
    return buf.getvalue().encode("utf-8")


def export_to_minio(
    oracle_conn: Any,
    s3_client: Any,
    *,
    table: str,
    bucket: str,
    target_date: str | None = None,
    run_id: str | None = None,
) -> dict[str, Any]:
    """Exporte le lot du jour en Parquet (Snappy) sur MinIO sans jamais écraser un fichier existant."""
    if target_date is None:
        target_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    if run_id is None:
        run_id = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"

    records = fetch_staging_day(oracle_conn, table, target_date)
    if not records:
        logger.warning("Aucune ligne dans %s pour le %s.", table, target_date)
        return {
            "rows": 0,
            "s3_uri": None,
            "parquet_bytes": 0,
            "csv_bytes": 0,
        }

    parquet_bytes = records_to_parquet_bytes(records)
    csv_bytes = records_to_csv_bytes(records)

    key = f"staging/{table}/dt={target_date}/part-{run_id}.parquet"
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=parquet_bytes,
        ContentType="application/octet-stream",
    )

    # Relecture immédiate depuis MinIO pour vérifier l'intégrité du fichier Parquet
    obj = s3_client.get_object(Bucket=bucket, Key=key)
    downloaded = obj["Body"].read()
    reloaded_table = pq.read_table(io.BytesIO(downloaded))

    s3_uri = f"s3://{bucket}/{key}"
    ratio = (len(csv_bytes) / len(parquet_bytes)) if parquet_bytes else 0.0
    logger.info(
        "%d lignes -> %s | Parquet (snappy): %d octets | CSV: %d octets (ratio %.2fx) | relu=%d lignes",
        len(records),
        s3_uri,
        len(parquet_bytes),
        len(csv_bytes),
        ratio,
        reloaded_table.num_rows,
    )

    return {
        "rows": reloaded_table.num_rows,
        "s3_uri": s3_uri,
        "key": key,
        "parquet_bytes": len(parquet_bytes),
        "csv_bytes": len(csv_bytes),
        "ratio": round(ratio, 2),
    }


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )
    table = sys.argv[1] if len(sys.argv) > 1 else "commandes_raw"
    target_date = sys.argv[2] if len(sys.argv) > 2 else None

    s3_cfg = load_s3_config()
    s3_client = boto3.client(
        "s3",
        endpoint_url=s3_cfg["endpoint_url"],
        aws_access_key_id=s3_cfg["access_key"],
        aws_secret_access_key=s3_cfg["secret_key"],
        region_name="us-east-1",
    )

    with get_connection() as oracle_conn:
        export_to_minio(
            oracle_conn,
            s3_client,
            table=table,
            bucket=s3_cfg["bucket"],
            target_date=target_date,
        )


if __name__ == "__main__":
    main()
