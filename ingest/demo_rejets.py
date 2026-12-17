"""Démonstration de validation et rejet de fausses données (TP 3 Tâche 1)."""

from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv

from ingest.db import get_connection
from ingest.store import store_page
from ingest.validate import split_valid_and_rejected, store_rejects

logger = logging.getLogger(__name__)

FAKE_BAD_COMMANDES = [
    {
        "id": 999001,
        "client_id": 12,
        "statut": "payee",
        "montant": -45.50,
        "created_at": "2026-12-17T10:00:00+00:00",
        "updated_at": "2026-12-17T10:00:00+00:00",
    },
    {
        "id": 999002,
        "client_id": 15,
        "statut": "statut_inconnu",
        "montant": 120.00,
        "created_at": "2026-12-17T10:00:00+00:00",
        "updated_at": "2026-12-17T10:00:00+00:00",
    },
    {
        "id": 999003,
        "client_id": None,
        "statut": "en_attente",
        "montant": 89.90,
        "created_at": "2026-12-17T10:00:00+00:00",
        "updated_at": "2026-12-17T10:00:00+00:00",
    },
    {
        "id": 999004,
        "client_id": 22,
        "statut": "livree",
        "montant": 50.00,
        "created_at": "2026-12-17T10:00:00+00:00",
        "updated_at": "pas-une-date",
    },
]


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )
    load_dotenv(dotenv_path=Path(__file__).resolve().parent.parent / ".env")
    run_id = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"

    valid, rejected = split_valid_and_rejected(FAKE_BAD_COMMANDES)
    with get_connection() as conn:
        inserted, duplicates = store_page(
            conn,
            table="commandes_raw",
            source="demo_rejets",
            endpoint="demo://bad-data",
            items=valid,
            run_id=run_id,
        )
        rejected_count = store_rejects(
            conn,
            source="demo_rejets",
            run_id=run_id,
            rejected_items=rejected,
        )
        with conn.cursor() as cur:
            cur.execute(
                "SELECT external_id, reason FROM commandes_rejets WHERE run_id = :1 ORDER BY id",
                [run_id],
            )
            for ext_id, reason in cur.fetchall():
                logger.info("REJET id=%s | raison=%s", ext_id, reason)

    logger.info(
        "demo_rejets %s : %d insérées en staging, %d doublons, %d rejetées dans commandes_rejets",
        run_id,
        inserted,
        duplicates,
        rejected_count,
    )


if __name__ == "__main__":
    main()
