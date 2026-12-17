"""Connecteur incrémental PostgreSQL -> Oracle staging.commandes_raw (TP 2 Partie 2)."""

from __future__ import annotations

import logging
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg
from dotenv import load_dotenv

from ingest.db import get_checkpoint, get_connection, save_checkpoint
from ingest.store import store_page
from ingest.validate import split_valid_and_rejected, store_rejects

logger = logging.getLogger(__name__)

CONNECTOR_NAME = "pg_commandes"
STAGING_TABLE = "commandes_raw"
ENDPOINT_LABEL = "postgresql://shop/commandes"
EPOCH_WATERMARK = "1970-01-01T00:00:00+00:00"


def load_pg_config(env_path: Path | None = None) -> dict[str, Any]:
    """Charge la configuration PostgreSQL depuis .env."""
    dotenv_file = env_path or Path(__file__).resolve().parent.parent / ".env"
    load_dotenv(dotenv_path=dotenv_file)

    pg_dsn = os.environ.get("PG_DSN", "").strip()
    if not pg_dsn:
        raise ValueError("Variable d'environnement PG_DSN manquante dans .env")

    return {
        "pg_dsn": pg_dsn,
        "batch_size": int(os.environ.get("PG_BATCH_SIZE", "500")),
    }


def _row_to_item(row: tuple[Any, ...]) -> dict[str, Any]:
    """Convertit un tuple PostgreSQL en dictionnaire JSON-sérialisable."""
    cmd_id, client_id, statut, montant, created_at, updated_at = row
    return {
        "id": int(cmd_id),
        "client_id": int(client_id),
        "statut": str(statut),
        "montant": float(montant),
        "created_at": created_at.isoformat() if isinstance(created_at, datetime) else str(created_at),
        "updated_at": updated_at.isoformat() if isinstance(updated_at, datetime) else str(updated_at),
    }


def extract_commandes(
    pg_conn: Any,
    oracle_conn: Any,
    *,
    batch_size: int = 500,
    run_id: str | None = None,
    validate: bool = True,
) -> dict[str, Any]:
    """Extrait incrémentalement shop.commandes par watermark (updated_at, id) vers staging."""
    if run_id is None:
        run_id = (
            f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S}"
            f"-{uuid.uuid4().hex[:8]}"
        )

    watermark = get_checkpoint(oracle_conn, CONNECTOR_NAME) or EPOCH_WATERMARK
    logger.info("Démarrage extraction incrémentale %s | watermark=%s", CONNECTOR_NAME, watermark)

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
        with pg_conn.cursor() as pg_cur:
            pg_cur.execute(sql, (watermark, batch_size))
            rows = pg_cur.fetchall()

        if not rows:
            break

        items = [_row_to_item(row) for row in rows]
        last_updated_at = items[-1]["updated_at"]

        if validate:
            valid_items, rejected_items = split_valid_and_rejected(items)
        else:
            valid_items, rejected_items = items, []

        inserted, duplicates = store_page(
            oracle_conn,
            table=STAGING_TABLE,
            source=CONNECTOR_NAME,
            endpoint=ENDPOINT_LABEL,
            items=valid_items,
            run_id=run_id,
        )

        rejected_count = 0
        if rejected_items:
            rejected_count = store_rejects(
                oracle_conn,
                source=CONNECTOR_NAME,
                run_id=run_id,
                rejected_items=rejected_items,
            )

        # Checkpoint écrit APRÈS le commit des données du lot
        save_checkpoint(oracle_conn, CONNECTOR_NAME, last_updated_at)
        watermark = last_updated_at

        batches += 1
        total_read += len(items)
        total_inserted += inserted
        total_duplicates += duplicates
        total_rejected += rejected_count

        logger.info(
            "lot=%d | lues=%d | insérées=%d | doublons=%d | rejetées=%d | watermark=%s",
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


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )
    cfg = load_pg_config()
    with psycopg.connect(cfg["pg_dsn"]) as pg_conn, get_connection() as oracle_conn:
        summary = extract_commandes(
            pg_conn,
            oracle_conn,
            batch_size=cfg["batch_size"],
        )

    logger.info(
        "run %s terminé : %d lues, %d insérées, %d doublons, %d rejetées (watermark=%s)",
        summary["run_id"],
        summary["total_read"],
        summary["total_inserted"],
        summary["total_duplicates"],
        summary["total_rejected"],
        summary["watermark"],
    )


if __name__ == "__main__":
    main()
