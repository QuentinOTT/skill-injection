"""Insertion idempotente des pages en table de staging Oracle."""

from __future__ import annotations

import hashlib
import json
import re
from typing import Any, Iterable

import oracledb

_TABLE_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def compute_payload_hash(item: dict[str, Any]) -> tuple[str, str]:
    """Sérialise un objet JSON de manière canonique et calcule son empreinte SHA-256."""
    raw = json.dumps(item, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    payload_hash = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    return raw, payload_hash


def store_page(
    conn: Any,
    *,
    table: str,
    source: str,
    endpoint: str,
    items: Iterable[dict[str, Any]],
    run_id: str,
    id_field: str = "id",
) -> tuple[int, int]:
    """Insère une page d'objets en staging, commite et retourne (insérées, doublons)."""
    if not _TABLE_NAME_RE.match(table):
        raise ValueError(f"Nom de table staging invalide : {table!r}")

    sql = (
        f"INSERT INTO {table} "
        "(source, endpoint, external_id, run_id, payload, payload_hash) "
        "VALUES (:1, :2, :3, :4, :5, :6)"
    )

    inserted = 0
    duplicates = 0

    with conn.cursor() as cursor:
        for item in items:
            raw, payload_hash = compute_payload_hash(item)
            external_id = str(item.get(id_field) or payload_hash)

            try:
                cursor.execute(
                    sql,
                    [source, endpoint, external_id, run_id, raw, payload_hash],
                )
                inserted += 1
            except oracledb.IntegrityError as exc:
                if "ORA-00001" in str(exc):
                    duplicates += 1
                else:
                    raise

    conn.commit()
    return inserted, duplicates
