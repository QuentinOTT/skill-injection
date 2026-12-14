"""Connexion Oracle et gestion de la table checkpoints."""

from __future__ import annotations

import os
from typing import Any

import oracledb

REQUIRED_DB_VARS = ("DB_USER", "DB_PASSWORD", "DB_DSN")


def get_db_config() -> dict[str, str]:
    """Lit la configuration Oracle depuis l'environnement (.env), sans valeur en dur."""
    missing = [var for var in REQUIRED_DB_VARS if not os.environ.get(var)]
    if missing:
        raise ValueError(
            f"Variables d'environnement Oracle manquantes : {', '.join(missing)}"
        )
    return {
        "user": os.environ["DB_USER"],
        "password": os.environ["DB_PASSWORD"],
        "dsn": os.environ["DB_DSN"],
    }


def get_connection() -> oracledb.Connection:
    """Ouvre une connexion Oracle à partir de la configuration d'environnement."""
    return oracledb.connect(**get_db_config())


def get_checkpoint(conn: Any, source: str) -> str | None:
    """Retourne la valeur de cursor_value enregistrée pour une source, ou None."""
    sql = "SELECT cursor_value FROM checkpoints WHERE source = :1"
    with conn.cursor() as cursor:
        cursor.execute(sql, [source])
        row = cursor.fetchone()
    if not row or not row[0]:
        return None
    return str(row[0])


def save_checkpoint(conn: Any, source: str, cursor_value: str) -> None:
    """Enregistre ou met à jour le checkpoint d'une source et commite."""
    sql = (
        "MERGE INTO checkpoints c "
        "USING (SELECT :1 AS source, :2 AS cursor_value FROM dual) s "
        "ON (c.source = s.source) "
        "WHEN MATCHED THEN "
        "  UPDATE SET c.cursor_value = s.cursor_value, c.updated_at = SYSTIMESTAMP "
        "WHEN NOT MATCHED THEN "
        "  INSERT (source, cursor_value, updated_at) "
        "  VALUES (s.source, s.cursor_value, SYSTIMESTAMP)"
    )
    with conn.cursor() as cursor:
        cursor.execute(sql, [source, cursor_value])
    conn.commit()


def reset_checkpoint(conn: Any, source: str, start_url: str) -> None:
    """Remet le checkpoint au début (start_url) en fin de pagination complète."""
    save_checkpoint(conn, source, start_url)
