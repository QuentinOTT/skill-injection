import logging
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path

import psycopg
from dotenv import load_dotenv

from ingest.db import connect, get_checkpoint, save_checkpoint
from ingest.store import store_page
from ingest.validate import split_valid_and_rejected, store_rejects

logger = logging.getLogger(__name__)

CONNECTOR = "pg_commandes"
TABLE = "commandes_raw"
ENDPOINT = "postgresql://shop/commandes"
DEFAULT_WATERMARK = "1970-01-01T00:00:00+00:00"


def load_pg_config(env_path=None):
    dotenv_file = env_path or Path(__file__).resolve().parent.parent / ".env"
    load_dotenv(dotenv_path=dotenv_file)
    pg_dsn = os.environ.get("PG_DSN", "").strip()
    if not pg_dsn:
        raise ValueError("PG_DSN manquant dans .env")
    return {
        "pg_dsn": pg_dsn,
        "batch_size": int(os.environ.get("PG_BATCH_SIZE", "500")),
    }


def _row_to_item(row):
    cmd_id, client_id, statut, montant, created_at, updated_at = row
    return {
        "id": int(cmd_id),
        "client_id": int(client_id),
        "statut": str(statut),
        "montant": float(montant),
        "created_at": created_at.isoformat() if isinstance(created_at, datetime) else str(created_at),
        "updated_at": updated_at.isoformat() if isinstance(updated_at, datetime) else str(updated_at),
    }


def extract_commandes(pg_conn, oracle_conn, batch_size=500, run_id=None, validate=True):
    if run_id is None:
        run_id = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"

    watermark = get_checkpoint(oracle_conn, CONNECTOR) or DEFAULT_WATERMARK
    logger.info("Demarrage %s (watermark=%s)", CONNECTOR, watermark)

    sql = (
        "SELECT id, client_id, statut, montant, created_at, updated_at "
        "FROM commandes "
        "WHERE updated_at > %s "
        "ORDER BY updated_at, id "
        "LIMIT %s"
    )

    batches = 0
    total_read = 0
    total_inserted = 0
    total_duplicates = 0
    total_rejected = 0

    while True:
        with pg_conn.cursor() as cur:
            cur.execute(sql, (watermark, batch_size))
            rows = cur.fetchall()

        if not rows:
            break

        items = [_row_to_item(r) for r in rows]
        last_updated = items[-1]["updated_at"]

        if validate:
            valid_items, rejected_items = split_valid_and_rejected(items)
        else:
            valid_items, rejected_items = items, []

        inserted, duplicates = store_page(
            oracle_conn,
            table=TABLE,
            source=CONNECTOR,
            endpoint=ENDPOINT,
            items=valid_items,
            run_id=run_id,
        )

        rejected_count = 0
        if rejected_items:
            rejected_count = store_rejects(oracle_conn, CONNECTOR, run_id, rejected_items)

        save_checkpoint(oracle_conn, CONNECTOR, last_updated)
        watermark = last_updated

        batches += 1
        total_read += len(items)
        total_inserted += inserted
        total_duplicates += duplicates
        total_rejected += rejected_count

        logger.info(
            "lot=%d lues=%d inserees=%d doublons=%d rejetees=%d watermark=%s",
            batches,
            len(items),
            inserted,
            duplicates,
            rejected_count,
            watermark,
        )

        if len(rows) < batch_size:
            break

    return {
        "run_id": run_id,
        "batches": batches,
        "total_read": total_read,
        "total_inserted": total_inserted,
        "total_duplicates": total_duplicates,
        "total_rejected": total_rejected,
        "watermark": watermark,
    }


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    cfg = load_pg_config()
    with psycopg.connect(cfg["pg_dsn"]) as pg_conn, connect() as oracle_conn:
        res = extract_commandes(pg_conn, oracle_conn, batch_size=cfg["batch_size"])
    logger.info(
        "run %s : %d lues, %d inserees, %d doublons, %d rejetees",
        res["run_id"],
        res["total_read"],
        res["total_inserted"],
        res["total_duplicates"],
        res["total_rejected"],
    )


if __name__ == "__main__":
    main()
