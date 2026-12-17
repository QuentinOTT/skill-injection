import json
from datetime import datetime

VALID_STATUTS = {"en_attente", "payee", "expediee", "livree", "annulee"}


def validate_commande(item):
    errors = []

    for field in ("id", "client_id", "statut", "montant", "updated_at"):
        if item.get(field) is None or str(item.get(field)).strip() == "":
            errors.append(f"champ obligatoire manquant: {field}")

    for field in ("id", "client_id"):
        val = item.get(field)
        if val is not None and str(val).strip() != "":
            try:
                if isinstance(val, bool) or int(val) <= 0:
                    errors.append(f"{field} invalide: {val}")
            except (TypeError, ValueError):
                errors.append(f"{field} non entier: {val}")

    montant = item.get("montant")
    if montant is not None and str(montant).strip() != "":
        try:
            m = float(montant)
            if m <= 0 or m > 100_000:
                errors.append(f"montant hors bornes: {montant}")
        except (TypeError, ValueError):
            errors.append(f"montant non numerique: {montant}")

    statut = item.get("statut")
    if statut is not None and str(statut).strip() != "":
        if str(statut) not in VALID_STATUTS:
            errors.append(f"statut interdit: {statut}")

    updated_at = item.get("updated_at")
    if updated_at is not None and str(updated_at).strip() != "":
        try:
            datetime.fromisoformat(str(updated_at).replace("Z", "+00:00"))
        except ValueError:
            errors.append(f"updated_at format ISO invalide: {updated_at}")

    return errors


def split_valid_and_rejected(items):
    valid = []
    rejected = []
    for item in items:
        reasons = validate_commande(item)
        if reasons:
            rejected.append((item, "; ".join(reasons)))
        else:
            valid.append(item)
    return valid, rejected


def store_rejects(conn, source, run_id, rejected_items, table="commandes_rejets"):
    if not rejected_items:
        return 0

    sql = (
        f"INSERT INTO {table} (source, external_id, run_id, reason, payload) "
        "VALUES (:1, :2, :3, :4, :5)"
    )
    count = 0
    with conn.cursor() as cur:
        for item, reason in rejected_items:
            raw = json.dumps(item, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)
            ext_id = str(item.get("id")) if item.get("id") is not None else "UNKNOWN"
            cur.execute(sql, [source, ext_id, run_id, reason[:1000], raw])
            count += 1
    conn.commit()
    return count
