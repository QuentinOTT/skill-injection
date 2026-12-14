"""Client HTTP robuste avec retry, backoff exponentiel avec jitter et Retry-After."""

from __future__ import annotations

import logging
import random
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Callable

import requests

logger = logging.getLogger(__name__)


class HttpClientError(Exception):
    """Erreur HTTP 4xx non réessayable (hors 429) avec le message de l'API."""

    def __init__(self, status_code: int, url: str, api_message: str) -> None:
        self.status_code = status_code
        self.url = url
        self.api_message = api_message
        super().__init__(f"HTTP {status_code} sur {url} : {api_message}")


class MaxRetriesExceededError(Exception):
    """Erreur levée lorsque le nombre maximal de tentatives est atteint."""


def _extract_api_message(response: requests.Response) -> str:
    """Extrait un message lisible depuis le corps JSON ou texte d'une réponse."""
    try:
        data = response.json()
        if isinstance(data, dict):
            for key in ("message", "error", "detail", "errors"):
                if key in data and data[key]:
                    return str(data[key])
            return str(data)
    except ValueError:
        pass

    text = (response.text or "").strip()
    if text:
        return text[:500]
    return response.reason or "Erreur HTTP sans détail"


def _parse_retry_after(value: str | None) -> float | None:
    """Interprète l'en-tête Retry-After (secondes ou date HTTP)."""
    if not value:
        return None
    raw = value.strip()
    try:
        seconds = float(raw)
        return max(0.0, seconds)
    except ValueError:
        pass

    try:
        dt = parsedate_to_datetime(raw)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        delta = (dt - datetime.now(timezone.utc)).total_seconds()
        return max(0.0, delta)
    except (TypeError, ValueError):
        return None


def _compute_backoff(
    attempt: int,
    base_delay: float,
    max_delay: float,
) -> float:
    """Calcule un délai exponentiel avec jitter, plafonné à max_delay."""
    exponential = base_delay * (2 ** (attempt - 1))
    jitter = random.uniform(0.0, min(1.0, exponential * 0.25))
    return min(exponential + jitter, max_delay)


def get_with_retry(
    url: str,
    *,
    params: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    timeout: float = 30.0,
    max_attempts: int = 5,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
    session: requests.Session | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> requests.Response:
    """Effectue un GET HTTP avec retry sur erreurs réseau, 429 et 5xx.

    - Jamais de retry sur les autres 4xx (lève HttpClientError).
    - Respecte Retry-After si présent.
    - Backoff exponentiel avec jitter plafonné à max_delay (60 s par défaut).
    """
    if max_attempts < 1:
        raise ValueError("max_attempts doit être >= 1")

    requester = session if session is not None else requests

    for attempt in range(1, max_attempts + 1):
        try:
            response = requester.get(
                url,
                params=params,
                headers=headers,
                timeout=timeout,
            )
        except requests.RequestException as exc:
            if attempt >= max_attempts:
                raise MaxRetriesExceededError(
                    f"Échec réseau après {max_attempts} tentatives sur {url} : {exc}"
                ) from exc
            wait = _compute_backoff(attempt, base_delay, max_delay)
            logger.warning(
                "Erreur réseau (tentative %d/%d) sur %s : %s. Nouvel essai dans %.2fs.",
                attempt,
                max_attempts,
                url,
                exc,
                wait,
            )
            sleep_fn(wait)
            continue

        status = response.status_code

        if 200 <= status < 300:
            return response

        if status == 429 or 500 <= status < 600:
            api_message = _extract_api_message(response)
            if attempt >= max_attempts:
                raise MaxRetriesExceededError(
                    f"HTTP {status} après {max_attempts} tentatives sur {url} : {api_message}"
                )

            retry_after = _parse_retry_after(response.headers.get("Retry-After"))
            if retry_after is not None:
                wait = min(retry_after, max_delay)
            else:
                wait = _compute_backoff(attempt, base_delay, max_delay)

            logger.warning(
                "HTTP %d (tentative %d/%d) sur %s : %s. Nouvel essai dans %.2fs.",
                status,
                attempt,
                max_attempts,
                url,
                api_message,
                wait,
            )
            sleep_fn(wait)
            continue

        if 400 <= status < 500:
            api_message = _extract_api_message(response)
            raise HttpClientError(status_code=status, url=url, api_message=api_message)

        response.raise_for_status()

    raise MaxRetriesExceededError(f"Abandon après {max_attempts} tentatives sur {url}")
