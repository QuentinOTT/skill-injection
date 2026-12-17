"""Transformation staging.commandes_raw -> integration.commandes (TP 3 Tâche 2)."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

from ingest.db import get_connection

logger = logging.getLogger(__name__)

MERGE_INTEGRATION_SQL = """
MERGE INTO commandes t
USING (
    SELECT commande_id, client_id, statut, montant, created_at, updated_at, payload_hash
    FROM (
        SELECT
            JSON_VALUE(payload, '$.id' RETURNING NUMBER(10)) AS commande_id,
            JSON_VALUE(payload, '$.client_id' RETURNING NUMBER(10)) AS client_id,
            JSON_VALUE(payload, '$.statut') AS statut,
            JSON_VALUE(payload, '$.montant' RETURNING NUMBER(10, 2)) AS montant,
            TO_TIMESTAMP_TZ(
                REPLACE(JSON_VALUE(payload, '$.created_at'), 'Z', '+00:00'),
                'YYYY-MM-DD"T"HH24:MI:SS.FF TZH:TZM'
            ) AS created_at,
            TO_TIMESTAMP_TZ(
                REPLACE(JSON_VALUE(payload, '$.updated_at'), 'Z', '+00:00'),
                'YYYY-MM-DD"T"HH24:MI:SS.FF TZH:TZM'
            ) AS updated_at,
            payload_hash,
            ROW_NUMBER() OVER (
                PARTITION BY JSON_VALUE(payload, '$.id' RETURNING NUMBER(10))
                ORDER BY JSON_VALUE(payload, '$.updated_at') DESC, ingested_at DESC, id DESC
            ) AS rn
        FROM staging.commandes_raw
    )
    WHERE rn = 1
) s
ON (t.commande_id = s.commande_id)
WHEN MATCHED THEN
    UPDATE SET
        t.client_id = s.client_id,
        t.statut = s.statut,
        t.montant = s.montant,
        t.created_at = s.created_at,
        t.updated_at = s.updated_at,
        t.source_payload_hash = s.payload_hash,
        t.loaded_at = SYSTIMESTAMP
    WHERE t.source_payload_hash <> s.payload_hash
WHEN NOT MATCHED THEN
    INSERT (commande_id, client_id, statut, montant, created_at, updated_at, source_payload_hash, loaded_at)
    VALUES (s.commande_id, s.client_id, s.statut, s.montant, s.created_at, s.updated_at, s.payload_hash, SYSTIMESTAMP)
"""


def run_transform_integration(conn: Any) -> dict[str, int]:
    """Exécute le MERGE idempotent vers integration.commandes et retourne les compteurs."""
    with conn.cursor() as cur:
        cur.execute(MERGE_INTEGRATION_SQL)
        changed = cur.rowcount
        cur.execute("SELECT COUNT(*) FROM commandes")
        total = int(cur.fetchone()[0])
    conn.commit()
    return {"changed": changed, "total": total}


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )
    load_dotenv(dotenv_path=Path(__file__).resolve().parent.parent / ".env")
    with get_connection(
        user_var="DB_INTEGRATION_USER",
        password_var="DB_INTEGRATION_PASSWORD",
    ) as conn:
        res = run_transform_integration(conn)
    logger.info(
        "integration.commandes : %d lignes insérées/mises à jour (total=%d)",
        res["changed"],
        res["total"],
    )


if __name__ == "__main__":
    main()
