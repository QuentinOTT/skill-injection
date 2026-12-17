import logging
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv

from ingest.db import connect, get_checkpoint, reset_checkpoint, save_checkpoint
from ingest.http import get_with_retry
from ingest.store import store_page

logger = logging.getLogger(__name__)


def load_config(env_path=None):
    dotenv_file = env_path or Path(__file__).resolve().parent.parent / ".env"
    load_dotenv(dotenv_path=dotenv_file)

    required = ("API_SOURCE", "API_START_URL", "STAGING_TABLE")
    missing = [v for v in required if not os.environ.get(v)]
    if missing:
        raise ValueError(f"Variables manquantes dans .env : {', '.join(missing)}")

    headers = {"Accept": "application/json"}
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


def _get_quota(response):
    for h in ("X-RateLimit-Remaining", "RateLimit-Remaining", "X-Quota-Remaining"):
        if response.headers.get(h) is not None:
            return response.headers[h]
    return "N/A"


def ingest_datagouv(
    conn,
    source,
    start_url,
    table,
    headers=None,
    timeout=30.0,
    max_attempts=5,
    run_id=None,
    session=None,
    sleep_fn=time.sleep,
):
    if run_id is None:
        run_id = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"

    current_url = get_checkpoint(conn, source) or start_url
    logger.info("Depart pagination : %s", current_url)

    pages = 0
    total_items = 0
    total_inserted = 0
    total_duplicates = 0

    while current_url:
        resp = get_with_retry(
            current_url,
            headers=headers,
            timeout=timeout,
            max_attempts=max_attempts,
            session=session,
            sleep_fn=sleep_fn,
        )
        data = resp.json()
        items = data.get("data", [])
        next_url = data.get("next_page")
        quota = _get_quota(resp)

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
            "page=%d url=%s objets=%d inserees=%d doublons=%d quota=%s",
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

        current_url = next_url

    return {
        "run_id": run_id,
        "pages": pages,
        "total_items": total_items,
        "total_inserted": total_inserted,
        "total_duplicates": total_duplicates,
    }


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    cfg = load_config()
    with connect() as conn, requests.Session() as session:
        res = ingest_datagouv(
            conn,
            source=cfg["source"],
            start_url=cfg["start_url"],
            table=cfg["table"],
            headers=cfg["headers"],
            timeout=cfg["timeout"],
            max_attempts=cfg["max_attempts"],
            session=session,
        )
    logger.info(
        "run %s : %d pages, %d objets (%d inserees, %d doublons)",
        res["run_id"],
        res["pages"],
        res["total_items"],
        res["total_inserted"],
        res["total_duplicates"],
    )


if __name__ == "__main__":
    main()
