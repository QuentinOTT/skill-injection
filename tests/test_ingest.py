import oracledb
import pytest
import requests
import responses

from ingest.datagouv import ingest_datagouv
from ingest.http import HttpClientError, MaxRetriesExceededError, get_with_retry
from ingest.store import store_page
from ingest.validate import split_valid_and_rejected


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self._result = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return None

    def execute(self, sql, params=None):
        params = params or []
        req = " ".join(sql.split()).upper()

        if req.startswith("INSERT INTO"):
            source, endpoint, ext_id, run_id, payload, payload_hash = params
            key = (source, ext_id, payload_hash)
            if key in self.conn.unique_keys:
                raise oracledb.IntegrityError("ORA-00001: unique constraint violated")
            self.conn.unique_keys.add(key)
            self.conn.rows.append(
                {
                    "source": source,
                    "endpoint": endpoint,
                    "external_id": ext_id,
                    "run_id": run_id,
                    "payload": payload,
                    "payload_hash": payload_hash,
                }
            )
            self._result = None
        elif req.startswith("SELECT CURSOR_VALUE FROM CHECKPOINTS"):
            value = self.conn.checkpoints.get(params[0])
            self._result = (value,) if value is not None else None
        elif req.startswith("MERGE INTO CHECKPOINTS"):
            connector, cursor_value = params
            self.conn.checkpoints[connector] = cursor_value
            self.conn.checkpoint_history.append(cursor_value)
            self._result = None
        else:
            raise AssertionError(f"Requete inattendue : {sql}")

    def fetchone(self):
        return self._result


class FakeConnection:
    def __init__(self, initial_checkpoints=None):
        self.rows = []
        self.unique_keys = set()
        self.checkpoints = dict(initial_checkpoints or {})
        self.checkpoint_history = []
        self.commits = 0

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.commits += 1


@responses.activate
def test_pagination_two_pages():
    page1 = "https://www.data.gouv.fr/api/1/datasets/?q=test&page=1&page_size=2"
    page2 = "https://www.data.gouv.fr/api/1/datasets/?q=test&page=2&page_size=2"

    responses.add(
        responses.GET,
        page1,
        json={"data": [{"id": "ds-1", "title": "Jeu 1"}, {"id": "ds-2", "title": "Jeu 2"}], "next_page": page2},
        headers={"X-RateLimit-Remaining": "99"},
        status=200,
    )
    responses.add(
        responses.GET,
        page2,
        json={"data": [{"id": "ds-3", "title": "Jeu 3"}], "next_page": None},
        headers={"X-RateLimit-Remaining": "98"},
        status=200,
    )

    conn = FakeConnection()
    res = ingest_datagouv(
        conn,
        source="datagouv",
        start_url=page1,
        table="datagouv_raw",
        run_id="run-1",
        sleep_fn=lambda _: None,
    )

    assert len(responses.calls) == 2
    assert res["pages"] == 2
    assert res["total_inserted"] == 3
    assert res["total_duplicates"] == 0
    assert conn.checkpoint_history == [page2, page1]
    assert conn.checkpoints["datagouv"] == page1
    assert conn.commits == 4


@responses.activate
def test_resume_from_checkpoint():
    page1 = "https://www.data.gouv.fr/api/1/datasets/?q=test&page=1&page_size=2"
    page2 = "https://www.data.gouv.fr/api/1/datasets/?q=test&page=2&page_size=2"

    responses.add(responses.GET, page2, json={"data": [{"id": "ds-3"}], "next_page": None}, status=200)

    conn = FakeConnection(initial_checkpoints={"datagouv": page2})
    res = ingest_datagouv(
        conn,
        source="datagouv",
        start_url=page1,
        table="datagouv_raw",
        run_id="run-2",
        sleep_fn=lambda _: None,
    )

    assert len(responses.calls) == 1
    assert responses.calls[0].request.url == page2
    assert res["total_inserted"] == 1
    assert conn.checkpoints["datagouv"] == page1


@responses.activate
def test_retry_429_then_success():
    url = "https://www.data.gouv.fr/api/1/datasets/?page=1"
    responses.add(responses.GET, url, json={"message": "Too many requests"}, headers={"Retry-After": "3"}, status=429)
    responses.add(responses.GET, url, json={"data": [{"id": "ok"}]}, status=200)

    sleeps = []
    resp = get_with_retry(url, sleep_fn=sleeps.append)

    assert resp.status_code == 200
    assert len(responses.calls) == 2
    assert sleeps == [3.0]


@responses.activate
def test_401_never_retried():
    url = "https://www.data.gouv.fr/api/1/datasets/?page=1"
    responses.add(responses.GET, url, json={"message": "Token invalide"}, status=401)

    sleeps = []
    with pytest.raises(HttpClientError) as err:
        get_with_retry(url, max_attempts=5, sleep_fn=sleeps.append)

    assert err.value.status_code == 401
    assert "Token invalide" in str(err.value)
    assert len(responses.calls) == 1
    assert sleeps == []


@responses.activate
def test_give_up_after_max_attempts_5xx():
    url = "https://www.data.gouv.fr/api/1/datasets/?page=1"
    for _ in range(5):
        responses.add(responses.GET, url, json={"message": "Service unavailable"}, status=503)

    sleeps = []
    with pytest.raises(MaxRetriesExceededError):
        get_with_retry(url, max_attempts=5, sleep_fn=sleeps.append)

    assert len(responses.calls) == 5
    assert len(sleeps) == 4
    assert all(0.0 < d <= 60.0 for d in sleeps)


@responses.activate
def test_give_up_after_max_attempts_network():
    url = "https://www.data.gouv.fr/api/1/datasets/?page=1"
    for _ in range(5):
        responses.add(responses.GET, url, body=requests.ConnectionError("Reseau coupe"))

    sleeps = []
    with pytest.raises(MaxRetriesExceededError):
        get_with_retry(url, max_attempts=5, sleep_fn=sleeps.append)

    assert len(responses.calls) == 5
    assert len(sleeps) == 4


def test_store_counts_duplicates():
    conn = FakeConnection()
    items = [
        {"id": "ds-1", "title": "A"},
        {"id": "ds-2", "title": "B"},
        {"id": "ds-1", "title": "A"},
    ]

    ins1, dup1 = store_page(conn, "datagouv_raw", "datagouv", "https://api/p1", items, "run-1")
    assert (ins1, dup1) == (2, 1)

    ins2, dup2 = store_page(conn, "datagouv_raw", "datagouv", "https://api/p1", items, "run-2")
    assert (ins2, dup2) == (0, 3)
    assert len(conn.rows) == 2
    assert conn.commits == 2


def test_validate_commande():
    items = [
        {"id": 1, "client_id": 10, "statut": "payee", "montant": 49.90, "updated_at": "2026-12-17T10:00:00+00:00"},
        {"id": 2, "client_id": 10, "statut": "inconnu", "montant": -5.0, "updated_at": "bad-date"},
        {"id": 3, "client_id": None, "statut": "livree", "montant": 20.0, "updated_at": "2026-12-17T10:00:00+00:00"},
    ]

    valid, rejected = split_valid_and_rejected(items)
    assert len(valid) == 1
    assert len(rejected) == 2
    assert "montant hors bornes" in rejected[0][1]
    assert "statut interdit" in rejected[0][1]
    assert "client_id" in rejected[1][1]
