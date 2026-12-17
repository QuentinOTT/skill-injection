import logging
from pathlib import Path

from dotenv import load_dotenv

from ingest.db import connect

logger = logging.getLogger(__name__)

MERGE_SQL = """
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


def run_transform_mart(conn):
    with conn.cursor() as cur:
        cur.execute(MERGE_SQL)
        changed = cur.rowcount
        cur.execute("SELECT COUNT(*), COALESCE(SUM(nb_lignes_source), 0) FROM ventes_jour")
        days, source_rows = cur.fetchone()
    conn.commit()
    return {"changed": changed, "days": int(days), "source_rows": int(source_rows)}


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    load_dotenv(dotenv_path=Path(__file__).resolve().parent.parent / ".env")
    with connect(user_var="DB_MART_USER", password_var="DB_MART_PASSWORD") as conn:
        res = run_transform_mart(conn)
    logger.info(
        "mart.ventes_jour : %d jours modifies (total=%d jours, %d lignes source)",
        res["changed"],
        res["days"],
        res["source_rows"],
    )


if __name__ == "__main__":
    main()
