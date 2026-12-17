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

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv

from ingest.db import connect

logger = logging.getLogger(__name__)
_TABLE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def load_s3_config(env_path=None):
    dotenv_file = env_path or Path(__file__).resolve().parent.parent / ".env"
    load_dotenv(dotenv_path=dotenv_file)

    required = ("S3_ENDPOINT", "S3_ACCESS_KEY", "S3_SECRET_KEY", "S3_BUCKET")
    missing = [v for v in required if not os.environ.get(v)]
    if missing:
        raise ValueError(f"Variables S3 manquantes dans .env : {', '.join(missing)}")

    return {
        "endpoint_url": os.environ["S3_ENDPOINT"].strip(),
        "access_key": os.environ["S3_ACCESS_KEY"].strip(),
        "secret_key": os.environ["S3_SECRET_KEY"].strip(),
        "bucket": os.environ["S3_BUCKET"].strip(),
    }


def fetch_staging_day(conn, table, target_date):
    if not _TABLE_RE.match(table):
        raise ValueError(f"Nom de table invalide : {table}")

    sql = (
        f"SELECT id, source, endpoint, external_id, ingested_at, run_id, payload, payload_hash "
        f"FROM {table} "
        "WHERE TRUNC(ingested_at AT TIME ZONE 'UTC') = TO_DATE(:1, 'YYYY-MM-DD') "
        "ORDER BY id"
    )
    records = []
    with conn.cursor() as cur:
        cur.execute(sql, [target_date])
        for row in cur.fetchall():
            row_id, source, endpoint, ext_id, ingested_at, run_id, payload, payload_hash = row
            if isinstance(payload, (dict, list)):
                payload_text = json.dumps(
                    payload,
                    sort_keys=True,
                    ensure_ascii=False,
                    default=lambda x: float(x) if hasattr(x, "as_tuple") else str(x),
                )
            else:
                payload_text = str(payload)
            records.append(
                {
                    "id": int(row_id),
                    "source": str(source),
                    "endpoint": str(endpoint),
                    "external_id": str(ext_id),
                    "ingested_at": ingested_at.isoformat() if isinstance(ingested_at, datetime) else str(ingested_at),
                    "run_id": str(run_id),
                    "payload": payload_text,
                    "payload_hash": str(payload_hash),
                }
            )
    return records


def records_to_parquet_bytes(records):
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


def records_to_csv_bytes(records):
    buf = io.StringIO()
    cols = ["id", "source", "endpoint", "external_id", "ingested_at", "run_id", "payload", "payload_hash"]
    writer = csv.DictWriter(buf, fieldnames=cols)
    writer.writeheader()
    writer.writerows(records)
    return buf.getvalue().encode("utf-8")


def export_to_minio(oracle_conn, s3_client, table, bucket, target_date=None, run_id=None):
    if target_date is None:
        target_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    if run_id is None:
        run_id = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"

    records = fetch_staging_day(oracle_conn, table, target_date)
    if not records:
        logger.warning("Aucune ligne dans %s pour %s", table, target_date)
        return {"rows": 0, "s3_uri": None, "parquet_bytes": 0, "csv_bytes": 0}

    parquet_bytes = records_to_parquet_bytes(records)
    csv_bytes = records_to_csv_bytes(records)

    key = f"staging/{table}/dt={target_date}/part-{run_id}.parquet"
    s3_client.put_object(Bucket=bucket, Key=key, Body=parquet_bytes)

    obj = s3_client.get_object(Bucket=bucket, Key=key)
    reloaded = pq.read_table(io.BytesIO(obj["Body"].read()))

    s3_uri = f"s3://{bucket}/{key}"
    ratio = len(csv_bytes) / len(parquet_bytes)
    logger.info(
        "%d lignes -> %s (Parquet: %d octets, CSV: %d octets, ratio %.2fx, relu=%d)",
        len(records),
        s3_uri,
        len(parquet_bytes),
        len(csv_bytes),
        ratio,
        reloaded.num_rows,
    )

    return {
        "rows": reloaded.num_rows,
        "s3_uri": s3_uri,
        "key": key,
        "parquet_bytes": len(parquet_bytes),
        "csv_bytes": len(csv_bytes),
        "ratio": round(ratio, 2),
    }


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    table = sys.argv[1] if len(sys.argv) > 1 else "commandes_raw"
    target_date = sys.argv[2] if len(sys.argv) > 2 else None

    cfg = load_s3_config()
    s3 = boto3.client(
        "s3",
        endpoint_url=cfg["endpoint_url"],
        aws_access_key_id=cfg["access_key"],
        aws_secret_access_key=cfg["secret_key"],
        region_name="us-east-1",
    )

    with connect() as conn:
        export_to_minio(conn, s3, table=table, bucket=cfg["bucket"], target_date=target_date)


if __name__ == "__main__":
    main()
