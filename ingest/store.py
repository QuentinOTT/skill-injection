import hashlib
import json
import re

import oracledb

_TABLE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def compute_payload_hash(item):
    raw = json.dumps(item, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    payload_hash = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    return raw, payload_hash


def store_page(conn, table, source, endpoint, items, run_id, id_field="id"):
    if not _TABLE_RE.match(table):
        raise ValueError(f"Nom de table invalide : {table}")

    sql = (
        f"INSERT INTO {table} "
        "(source, endpoint, external_id, run_id, payload, payload_hash) "
        "VALUES (:1, :2, :3, :4, :5, :6)"
    )

    inserted = 0
    duplicates = 0

    with conn.cursor() as cur:
        for item in items:
            raw, payload_hash = compute_payload_hash(item)
            external_id = str(item.get(id_field) or payload_hash)
            try:
                cur.execute(sql, [source, endpoint, external_id, run_id, raw, payload_hash])
                inserted += 1
            except oracledb.IntegrityError as exc:
                if "ORA-00001" in str(exc):
                    duplicates += 1
                else:
                    raise

    conn.commit()
    return inserted, duplicates
