import logging
import random
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import requests

logger = logging.getLogger(__name__)

RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class HttpClientError(Exception):
    def __init__(self, status_code, url, api_message):
        self.status_code = status_code
        self.url = url
        self.api_message = api_message
        super().__init__(f"HTTP {status_code} sur {url} : {api_message}")


class MaxRetriesExceededError(Exception):
    pass


def _extract_message(response):
    try:
        data = response.json()
        if isinstance(data, dict):
            for key in ("message", "error", "detail", "errors"):
                if data.get(key):
                    return str(data[key])
            return str(data)
    except ValueError:
        pass

    text = (response.text or "").strip()
    return text[:500] if text else (response.reason or "Erreur HTTP")


def _parse_retry_after(value):
    if not value:
        return None
    raw = value.strip()
    try:
        return max(0.0, float(raw))
    except ValueError:
        pass

    try:
        dt = parsedate_to_datetime(raw)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return max(0.0, (dt - datetime.now(timezone.utc)).total_seconds())
    except (TypeError, ValueError):
        return None


def _backoff(attempt, base_delay, max_delay):
    delay = base_delay * (2 ** (attempt - 1))
    jitter = random.uniform(0.0, min(1.0, delay * 0.25))
    return min(delay + jitter, max_delay)


def get_with_retry(
    url,
    params=None,
    headers=None,
    timeout=30.0,
    max_attempts=5,
    base_delay=1.0,
    max_delay=60.0,
    session=None,
    sleep_fn=time.sleep,
):
    client = session or requests

    for attempt in range(1, max_attempts + 1):
        try:
            response = client.get(url, params=params, headers=headers, timeout=timeout)
        except requests.RequestException as exc:
            if attempt >= max_attempts:
                raise MaxRetriesExceededError(
                    f"Echec reseau apres {max_attempts} tentatives sur {url} : {exc}"
                ) from exc
            wait = _backoff(attempt, base_delay, max_delay)
            logger.warning("Erreur reseau (%d/%d) sur %s, retry dans %.2fs", attempt, max_attempts, url, wait)
            sleep_fn(wait)
            continue

        status = response.status_code

        if 200 <= status < 300:
            return response

        if status in RETRYABLE_STATUS or 500 <= status < 600:
            msg = _extract_message(response)
            if attempt >= max_attempts:
                raise MaxRetriesExceededError(
                    f"HTTP {status} apres {max_attempts} tentatives sur {url} : {msg}"
                )
            retry_after = _parse_retry_after(response.headers.get("Retry-After"))
            wait = min(retry_after, max_delay) if retry_after is not None else _backoff(attempt, base_delay, max_delay)
            logger.warning("HTTP %d (%d/%d) sur %s, retry dans %.2fs", status, attempt, max_attempts, url, wait)
            sleep_fn(wait)
            continue

        if 400 <= status < 500:
            raise HttpClientError(status, url, _extract_message(response))

        response.raise_for_status()

    raise MaxRetriesExceededError(f"Abandon apres {max_attempts} tentatives sur {url}")
