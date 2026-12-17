"""Tests unitaires hors réseau et hors base pour le connecteur robuste."""

from __future__ import annotations

from typing import Any

import oracledb
import pytest
import requests
import responses

from ingest.datagouv import ingest_datagouv
from ingest.http import HttpClientError, MaxRetriesExceededError, get_with_retry
from ingest.store import store_page


class FakeCursor:
    """Faux curseur Oracle simulant la table de staging (contrainte unique) et checkpoints."""

    def __init__(self, conn: "FakeConnection") -> None:
        self.conn = conn
        self._result: tuple[Any, ...] | None = None

    def __enter__(self) -> "FakeCursor":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        return None

    def execute(self, sql: str, params: list[Any] | None = None) -> None:
        params = params or []
        normalized = " ".join(sql.split()).upper()

        if normalized.startswith("INSERT INTO"):
            source, endpoint, external_id, run_id, payload, payload_hash = params
            key = (source, external_id, payload_hash)
            if key in self.conn.unique_keys:
                raise oracledb.IntegrityError(
                    "ORA-00001: unique constraint (STAGING.UQ_DATAGOUV_RAW) violated"
                )
            self.conn.unique_keys.add(key)
            self.conn.rows.append(
                {
                    "source": source,
                    "endpoint": endpoint,
                    "external_id": external_id,
                    "run_id": run_id,
                    "payload": payload,
                    "payload_hash": payload_hash,
                }
            )
            self._result = None
        elif normalized.startswith("SELECT CURSOR_VALUE FROM CHECKPOINTS"):
            connector = params[0]
            value = self.conn.checkpoints.get(connector)
            self._result = (value,) if value is not None else None
        elif normalized.startswith("MERGE INTO CHECKPOINTS"):
            connector, cursor_value = params
            self.conn.checkpoints[connector] = cursor_value
            self.conn.checkpoint_history.append(cursor_value)
            self._result = None
        else:
            raise AssertionError(f"Requête SQL inattendue dans le faux curseur : {sql}")

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._result


class FakeConnection:
    """Fausse connexion Oracle en mémoire."""

    def __init__(self, initial_checkpoints: dict[str, str] | None = None) -> None:
        self.rows: list[dict[str, Any]] = []
        self.unique_keys: set[tuple[str, str, str]] = set()
        self.checkpoints: dict[str, str] = dict(initial_checkpoints or {})
        self.checkpoint_history: list[str] = []
        self.commits: int = 0

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)

    def commit(self) -> None:
        self.commits += 1


@responses.activate
def test_pagination_two_pages() -> None:
    """Pagination sur deux pages : suit next_page, stocke, checkpointe puis remet à zéro."""
    page1_url = "https://www.data.gouv.fr/api/1/datasets/?q=test&page=1&page_size=2"
    page2_url = "https://www.data.gouv.fr/api/1/datasets/?q=test&page=2&page_size=2"

    responses.add(
        responses.GET,
        page1_url,
        json={
            "data": [
                {"id": "ds-1", "title": "Jeu 1"},
                {"id": "ds-2", "title": "Jeu 2"},
            ],
            "next_page": page2_url,
        },
        headers={"X-RateLimit-Remaining": "99"},
        status=200,
    )
    responses.add(
        responses.GET,
        page2_url,
        json={
            "data": [
                {"id": "ds-3", "title": "Jeu 3"},
            ],
            "next_page": None,
        },
        headers={"X-RateLimit-Remaining": "98"},
        status=200,
    )

    conn = FakeConnection()
    summary = ingest_datagouv(
        conn,
        source="datagouv",
        start_url=page1_url,
        table="datagouv_raw",
        run_id="run-test-1",
        sleep_fn=lambda _: None,
    )

    assert len(responses.calls) == 2
    assert summary["pages"] == 2
    assert summary["total_items"] == 3
    assert summary["total_inserted"] == 3
    assert summary["total_duplicates"] == 0
    assert len(conn.rows) == 3
    assert conn.checkpoint_history == [page2_url, page1_url]
    assert conn.checkpoints["datagouv"] == page1_url
    assert conn.commits == 4  # 2 commits de pages + 2 commits de checkpoints


@responses.activate
def test_resume_from_checkpoint() -> None:
    """Au démarrage, le connecteur repart du checkpoint enregistré et le remet au début à la fin."""
    page1_url = "https://www.data.gouv.fr/api/1/datasets/?q=test&page=1&page_size=2"
    page2_url = "https://www.data.gouv.fr/api/1/datasets/?q=test&page=2&page_size=2"

    responses.add(
        responses.GET,
        page2_url,
        json={"data": [{"id": "ds-3", "title": "Jeu 3"}], "next_page": None},
        status=200,
    )

    conn = FakeConnection(initial_checkpoints={"datagouv": page2_url})
    summary = ingest_datagouv(
        conn,
        source="datagouv",
        start_url=page1_url,
        table="datagouv_raw",
        run_id="run-resume",
        sleep_fn=lambda _: None,
    )

    assert len(responses.calls) == 1
    assert responses.calls[0].request.url == page2_url
    assert summary["pages"] == 1
    assert summary["total_inserted"] == 1
    assert conn.checkpoints["datagouv"] == page1_url


@responses.activate
def test_retry_429_then_success_respects_retry_after() -> None:
    """Un HTTP 429 est réessayé en respectant Retry-After, puis retourne le succès 200."""
    url = "https://www.data.gouv.fr/api/1/datasets/?page=1"
    responses.add(
        responses.GET,
        url,
        json={"message": "Too many requests"},
        headers={"Retry-After": "3"},
        status=429,
    )
    responses.add(
        responses.GET,
        url,
        json={"data": [{"id": "ds-ok"}]},
        status=200,
    )

    sleeps: list[float] = []
    resp = get_with_retry(url, sleep_fn=sleeps.append)

    assert resp.status_code == 200
    assert resp.json()["data"][0]["id"] == "ds-ok"
    assert len(responses.calls) == 2
    assert sleeps == [3.0]


@responses.activate
def test_401_never_retried() -> None:
    """Un HTTP 401 n'est jamais réessayé et lève HttpClientError avec le message de l'API."""
    url = "https://www.data.gouv.fr/api/1/datasets/?page=1"
    responses.add(
        responses.GET,
        url,
        json={"message": "Token API invalide"},
        status=401,
    )

    sleeps: list[float] = []
    with pytest.raises(HttpClientError) as exc_info:
        get_with_retry(url, max_attempts=5, sleep_fn=sleeps.append)

    assert exc_info.value.status_code == 401
    assert "Token API invalide" in str(exc_info.value)
    assert len(responses.calls) == 1
    assert sleeps == []


@responses.activate
def test_give_up_after_max_attempts_on_5xx() -> None:
    """Abandon après exactement max_attempts (5) tentatives sur erreurs 5xx."""
    url = "https://www.data.gouv.fr/api/1/datasets/?page=1"
    for _ in range(5):
        responses.add(
            responses.GET,
            url,
            json={"message": "Service unavailable"},
            status=503,
        )

    sleeps: list[float] = []
    with pytest.raises(MaxRetriesExceededError):
        get_with_retry(url, max_attempts=5, base_delay=1.0, max_delay=60.0, sleep_fn=sleeps.append)

    assert len(responses.calls) == 5
    assert len(sleeps) == 4
    assert all(0.0 < delay <= 60.0 for delay in sleeps)


@responses.activate
def test_give_up_after_max_attempts_on_network_error() -> None:
    """Abandon après exactement max_attempts (5) tentatives sur erreur réseau."""
    url = "https://www.data.gouv.fr/api/1/datasets/?page=1"
    for _ in range(5):
        responses.add(
            responses.GET,
            url,
            body=requests.ConnectionError("Connexion réseau coupée"),
        )

    sleeps: list[float] = []
    with pytest.raises(MaxRetriesExceededError):
        get_with_retry(url, max_attempts=5, sleep_fn=sleeps.append)

    assert len(responses.calls) == 5
    assert len(sleeps) == 4


def test_store_counts_duplicates() -> None:
    """store_page insère les nouveaux objets et compte correctement les doublons ORA-00001."""
    conn = FakeConnection()
    items = [
        {"id": "ds-1", "title": "Jeu A"},
        {"id": "ds-2", "title": "Jeu B"},
        {"id": "ds-1", "title": "Jeu A"},  # doublon dans la même page
    ]

    inserted_1, duplicates_1 = store_page(
        conn,
        table="datagouv_raw",
        source="datagouv",
        endpoint="https://www.data.gouv.fr/api/1/datasets/?page=1",
        items=items,
        run_id="run-1",
    )
    assert (inserted_1, duplicates_1) == (2, 1)

    inserted_2, duplicates_2 = store_page(
        conn,
        table="datagouv_raw",
        source="datagouv",
        endpoint="https://www.data.gouv.fr/api/1/datasets/?page=1",
        items=items,
        run_id="run-2",
    )
    assert (inserted_2, duplicates_2) == (0, 3)
    assert len(conn.rows) == 2
    assert conn.commits == 2


def test_validate_commande_rules() -> None:
    """TP 3 Tâche 1 : vérifie que les règles de validation acceptent le valide et rejettent l'invalide."""
    from ingest.validate import split_valid_and_rejected

    items = [
        {
            "id": 1,
            "client_id": 10,
            "statut": "payee",
            "montant": 49.90,
            "updated_at": "2026-12-17T10:00:00+00:00",
        },
        {
            "id": 2,
            "client_id": 10,
            "statut": "inconnu",
            "montant": -5.0,
            "updated_at": "date-invalide",
        },
        {
            "id": 3,
            "client_id": None,
            "statut": "livree",
            "montant": 20.0,
            "updated_at": "2026-12-17T10:00:00+00:00",
        },
    ]

    valid, rejected = split_valid_and_rejected(items)
    assert len(valid) == 1
    assert valid[0]["id"] == 1
    assert len(rejected) == 2
    assert "montant hors bornes" in rejected[0][1]
    assert "statut interdit" in rejected[0][1]
    assert "updated_at format ISO invalide" in rejected[0][1]
    assert "champ obligatoire manquant: client_id" in rejected[1][1]
