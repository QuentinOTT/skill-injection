"""Règles de validation avant insertion en staging et persistance des rejets (TP 3 - Tâche 1)."""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any, Iterable

VALID_STATUTS = frozenset({"en_attente", "payee", "expediee", "livree", "annulee"})


def validate_commande(item: dict[str, Any]) -> list[str]:
    """Vérifie 5 règles métier sur une commande et renvoie la liste des anomalies (vide si valide).

    Règles vérifiées :
    1. Champs obligatoires présents et non nuls : id, client_id, statut, montant, updated_at.
    2. Identifiants entiers strictement positifs (id > 0, client_id > 0).
    3. Montant numérique strictement positif (0 < montant <= 100000).
    4. Statut dans la liste des valeurs permises (en_attente, payee, expediee, livree, annulee).
    5. Date updated_at au format ISO-8601 valide.
    """
    errors: list[str] = []

    # Règle 1 : champs obligatoires
    for field in ("id", "client_id", "statut", "montant", "updated_at"):
        if item.get(field) is None or str(item.get(field)).strip() == "":
            errors.append(f"champ obligatoire manquant: {field}")

    # Règle 2 : types & bornes des identifiants
    for id_field in ("id", "client_id"):
        val = item.get(id_field)
        if val is not None and str(val).strip() != "":
            try:
                if isinstance(val, bool) or int(val) <= 0:
                    errors.append(f"{id_field} doit être un entier > 0 (reçu: {val!r})")
            except (TypeError, ValueError):
                errors.append(f"{id_field} non entier (reçu: {val!r})")

    # Règle 3 : type & bornes du montant
    montant = item.get("montant")
    if montant is not None and str(montant).strip() != "":
        try:
            montant_f = float(montant)
            if montant_f <= 0 or montant_f > 100_000:
                errors.append(f"montant hors bornes ]0, 100000] (reçu: {montant!r})")
        except (TypeError, ValueError):
            errors.append(f"montant non numérique (reçu: {montant!r})")

    # Règle 4 : liste de valeurs permises pour statut
    statut = item.get("statut")
    if statut is not None and str(statut).strip() != "":
        if str(statut) not in VALID_STATUTS:
            errors.append(f"statut interdit: {statut!r}")

    # Règle 5 : date ISO-8601 valide
    updated_at = item.get("updated_at")
    if updated_at is not None and str(updated_at).strip() != "":
        try:
            datetime.fromisoformat(str(updated_at).replace("Z", "+00:00"))
        except ValueError:
            errors.append(f"updated_at format ISO invalide (reçu: {updated_at!r})")

    return errors


def split_valid_and_rejected(
    items: Iterable[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[tuple[dict[str, Any], str]]]:
    """Sépare un lot de commandes en (valides, rejetées avec raison)."""
    valid: list[dict[str, Any]] = []
    rejected: list[tuple[dict[str, Any], str]] = []
    for item in items:
        reasons = validate_commande(item)
        if reasons:
            rejected.append((item, "; ".join(reasons)))
        else:
            valid.append(item)
    return valid, rejected


def store_rejects(
    conn: Any,
    *,
    source: str,
    run_id: str,
    rejected_items: list[tuple[dict[str, Any], str]],
    table: str = "commandes_rejets",
) -> int:
    """Insère les lignes rejetées dans staging.commandes_rejets avec la raison et commite."""
    if not rejected_items:
        return 0

    sql = (
        f"INSERT INTO {table} (source, external_id, run_id, reason, payload) "
        "VALUES (:1, :2, :3, :4, :5)"
    )
    count = 0
    with conn.cursor() as cursor:
        for item, reason in rejected_items:
            raw = json.dumps(item, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)
            external_id = str(item.get("id")) if item.get("id") is not None else "UNKNOWN"
            cursor.execute(sql, [source, external_id, run_id, reason[:1000], raw])
            count += 1
    conn.commit()
    return count
