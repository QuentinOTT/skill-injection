"""Connexion Oracle et gestion de la table checkpoints."""

from __future__ import annotations

import os
from typing import Any

import oracledb

REQUIRED_DB_VARS = ("DB_USER", "DB_PASSWORD", "DB_DSN")


def get_db_config(
    *,
    user_var: str = "DB_USER",
    password_var: str = "DB_PASSWORD",
    dsn_var: str = "DB_DSN",
) -> dict[str, str]:
    """Lit la configuration Oracle depuis l'environnement (.env), sans valeur en dur."""
    required = (user_var, password_var, dsn_var)
    missing = [var for var in required if not os.environ.get(var)]
    if missing:
        raise ValueError(
            f"Variables d'environnement Oracle manquantes : {', '.join(missing)}"
        )
    return {
        "user": os.environ[user_var],
        "password": os.environ[password_var],
        "dsn": os.environ[dsn_var],
    }


def get_connection(
    *,
    user_var: str = "DB_USER",
    password_var: str = "DB_PASSWORD",
    dsn_var: str = "DB_DSN",
) -> oracledb.Connection:
    """Ouvre une connexion Oracle à partir de la configuration d'environnement."""
    return oracledb.connect(
        **get_db_config(user_var=user_var, password_var=password_var, dsn_var=dsn_var)
    )


# Alias attendu par les vérifications de la Séance 4 (Airflow)
connect = get_connection


def get_checkpoint(conn: Any, connector: str) -> str | None:
    """Retourne la valeur de cursor_value enregistrée pour un connecteur, ou None."""
    sql = "SELECT cursor_value FROM checkpoints WHERE connector = :1"
    with conn.cursor() as cursor:
        cursor.execute(sql, [connector])
        row = cursor.fetchone()
    if not row or not row[0]:
        return None
    return str(row[0])


def save_checkpoint(conn: Any, connector: str, cursor_value: str) -> None:
    """Enregistre ou met à jour le checkpoint d'un connecteur et commite."""
    sql = (
        "MERGE INTO checkpoints c "
        "USING (SELECT :1 AS connector, :2 AS cursor_value FROM dual) s "
        "ON (c.connector = s.connector) "
        "WHEN MATCHED THEN "
        "  UPDATE SET c.cursor_value = s.cursor_value, c.updated_at = SYSTIMESTAMP "
        "WHEN NOT MATCHED THEN "
        "  INSERT (connector, cursor_value, updated_at) "
        "  VALUES (s.connector, s.cursor_value, SYSTIMESTAMP)"
    )
    with conn.cursor() as cursor:
        cursor.execute(sql, [connector, cursor_value])
    conn.commit()


# Alias compatible avec la terminologie du cours
set_checkpoint = save_checkpoint


def reset_checkpoint(conn: Any, connector: str, start_url: str) -> None:
    """Remet le checkpoint au début (start_url) en fin de pagination complète."""
    save_checkpoint(conn, connector, start_url)
