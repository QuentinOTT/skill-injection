"""Connecteur robuste data.gouv.fr assemblant http, store et db."""

from __future__ import annotations

import logging
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

import requests
from dotenv import load_dotenv

from ingest.db import (
    get_checkpoint,
    get_connection,
    reset_checkpoint,
    save_checkpoint,
)
from ingest.http import get_with_retry
from ingest.store import store_page

logger = logging.getLogger(__name__)

REQUIRED_API_VARS = ("API_SOURCE", "API_START_URL", "STAGING_TABLE")


def load_config(env_path: Path | None = None) -> dict[str, Any]:
    """Charge la configuration depuis .env via python-dotenv (aucune valeur en dur)."""
    dotenv_file = env_path or Path(__file__).resolve().parent.parent / ".env"
    load_dotenv(dotenv_path=dotenv_file)

    missing = [var for var in REQUIRED_API_VARS if not os.environ.get(var)]
    if missing:
        raise ValueError(
            f"Variables d'environnement API manquantes dans .env : {', '.join(missing)}"
        )

    headers: dict[str, str] = {"Accept": "application/json"}
    token = os.environ.get("API_TOKEN", "").strip()
    if token:
        headers["X-API-KEY"] = token

    return {
        "source": os.environ["API_SOURCE"].strip(),
        "start_url": os.environ["API_START_URL"].strip(),
        "table": os.environ["STAGING_TABLE"].strip(),
        "headers": headers,
        "timeout": float(os.environ.get("HTTP_TIMEOUT", "30")),
        "max_attempts": int(os.environ.get("HTTP_MAX_ATTEMPTS", "5")),
    }


def _extract_quota(response: requests.Response) -> str:
    """Retourne le quota restant si l'API fournit un en-tête de rate-limit."""
    for header in ("X-RateLimit-Remaining", "RateLimit-Remaining", "X-Quota-Remaining"):
        value = response.headers.get(header)
        if value is not None:
            return value
    return "N/A"


def ingest_datagouv(
    conn: Any,
    *,
    source: str,
    start_url: str,
    table: str,
    headers: dict[str, str] | None = None,
    timeout: float = 30.0,
    max_attempts: int = 5,
    run_id: str | None = None,
    session: requests.Session | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Parcourt toute la pagination data.gouv.fr, stocke et checkpointe chaque page."""
    if run_id is None:
        run_id = (
            f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S}"
            f"-{uuid.uuid4().hex[:8]}"
        )

    checkpoint = get_checkpoint(conn, source)
    if checkpoint:
        current_url: str | None = checkpoint
        logger.info("Reprise depuis le checkpoint : %s", current_url)
    else:
        current_url = start_url
        logger.info("Démarrage depuis l'URL initiale : %s", current_url)

    pages = 0
    total_items = 0
    total_inserted = 0
    total_duplicates = 0

    while current_url:
        response = get_with_retry(
            current_url,
            headers=headers,
            timeout=timeout,
            max_attempts=max_attempts,
            session=session,
            sleep_fn=sleep_fn,
        )
        payload = response.json()
        items = payload.get("data", [])
        next_url = payload.get("next_page")
        quota = _extract_quota(response)

        inserted, duplicates = store_page(
            conn,
            table=table,
            source=source,
            endpoint=current_url,
            items=items,
            run_id=run_id,
        )

        pages += 1
        total_items += len(items)
        total_inserted += inserted
        total_duplicates += duplicates

        logger.info(
            "page=%d | url=%s | objets=%d | insérées=%d | doublons=%d | quota_restant=%s",
            pages,
            current_url,
            len(items),
            inserted,
            duplicates,
            quota,
        )

        if next_url:
            save_checkpoint(conn, source, next_url)
        else:
            reset_checkpoint(conn, source, start_url)
            logger.info("Pagination terminée : checkpoint remis à %s", start_url)

        current_url = next_url

    return {
        "run_id": run_id,
        "pages": pages,
        "total_items": total_items,
        "total_inserted": total_inserted,
        "total_duplicates": total_duplicates,
    }


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )
    config = load_config()
    with get_connection() as conn, requests.Session() as session:
        summary = ingest_datagouv(
            conn,
            source=config["source"],
            start_url=config["start_url"],
            table=config["table"],
            headers=config["headers"],
            timeout=config["timeout"],
            max_attempts=config["max_attempts"],
            session=session,
        )
    logger.info(
        "run %s terminé : %d pages, %d objets (%d insérées, %d doublons)",
        summary["run_id"],
        summary["pages"],
        summary["total_items"],
        summary["total_inserted"],
        summary["total_duplicates"],
    )


if __name__ == "__main__":
    main()
