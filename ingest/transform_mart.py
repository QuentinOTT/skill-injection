"""Transformation integration.commandes -> mart.ventes_jour (TP 3 Tâche 3)."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

from ingest.db import get_connection

logger = logging.getLogger(__name__)

MERGE_MART_SQL = """
MERGE INTO ventes_jour t
USING (
    SELECT
        TRUNC(created_at AT TIME ZONE 'UTC') AS jour,
        COUNT(*) AS nb_commandes,
        ROUND(SUM(montant), 2) AS ca_total,
        ROUND(AVG(montant), 2) AS panier_moyen,
        COUNT(*) AS nb_lignes_source
    FROM integration.commandes
    WHERE statut <> 'annulee'
    GROUP BY TRUNC(created_at AT TIME ZONE 'UTC')
) s
ON (t.jour = s.jour)
WHEN MATCHED THEN
    UPDATE SET
        t.nb_commandes = s.nb_commandes,
        t.ca_total = s.ca_total,
        t.panier_moyen = s.panier_moyen,
        t.nb_lignes_source = s.nb_lignes_source,
        t.updated_at = SYSTIMESTAMP
    WHERE t.nb_commandes <> s.nb_commandes
       OR t.ca_total <> s.ca_total
       OR t.panier_moyen <> s.panier_moyen
       OR t.nb_lignes_source <> s.nb_lignes_source
WHEN NOT MATCHED THEN
    INSERT (jour, nb_commandes, ca_total, panier_moyen, nb_lignes_source, updated_at)
    VALUES (s.jour, s.nb_commandes, s.ca_total, s.panier_moyen, s.nb_lignes_source, SYSTIMESTAMP)
"""


def run_transform_mart(conn: Any) -> dict[str, int]:
    """Exécute le MERGE idempotent vers mart.ventes_jour et retourne les compteurs."""
    with conn.cursor() as cur:
        cur.execute(MERGE_MART_SQL)
        changed = cur.rowcount
        cur.execute("SELECT COUNT(*), COALESCE(SUM(nb_lignes_source), 0) FROM ventes_jour")
        days, source_rows = cur.fetchone()
    conn.commit()
    return {
        "changed": changed,
        "days": int(days),
        "source_rows": int(source_rows),
    }


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )
    load_dotenv(dotenv_path=Path(__file__).resolve().parent.parent / ".env")
    with get_connection(
        user_var="DB_MART_USER",
        password_var="DB_MART_PASSWORD",
    ) as conn:
        res = run_transform_mart(conn)
    logger.info(
        "mart.ventes_jour : %d jours insérés/mis à jour (total_jours=%d, lignes_source=%d)",
        res["changed"],
        res["days"],
        res["source_rows"],
    )


if __name__ == "__main__":
    main()
