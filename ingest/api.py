"""Client for the ODRE (Open Data Reseaux Energies) Explore API v2.1.

Dataset: "Donnees eCO2mix nationales temps reel" (RTE), Licence Ouverte v2.0 (Etalab)
https://odre.opendatasoft.com/explore/dataset/eco2mix-national-tr/
"""

from __future__ import annotations

import logging
import time
from datetime import datetime

import requests

BASE_URL = "https://odre.opendatasoft.com/api/explore/v2.1/catalog/datasets/eco2mix-national-tr/exports/json"
FIELDS = [
    "date_heure",
    "consommation",
    "prevision_j1",
    "prevision_j",
    "nucleaire",
    "eolien",
    "solaire",
    "hydraulique",
    "gaz",
    "charbon",
    "fioul",
    "bioenergies",
    "pompage",
    "ech_physiques",
    "stockage_batterie",
    "destockage_batterie",
    "taux_co2",
]

log = logging.getLogger(__name__)


class ApiError(RuntimeError):
    pass


def fetch_since(
    since: datetime | None,
    session: requests.Session | None = None,
    retries: int = 4,
    backoff_seconds: float = 2.0,
    timeout: int = 60,
) -> list[dict]:
    """Return every record with date_heure >= since (all records when since is None).

    The export endpoint returns the full filtered result in one response (no
    pagination limit). Transient errors (network, 429, 5xx) are retried with
    exponential backoff; other HTTP errors fail fast.
    """
    params = {"select": ",".join(FIELDS), "order_by": "date_heure"}
    if since is not None:
        params["where"] = f'date_heure >= "{since.isoformat()}"'
    http = session or requests.Session()
    for attempt in range(1, retries + 1):
        try:
            resp = http.get(BASE_URL, params=params, timeout=timeout)
            if resp.status_code == 429 or resp.status_code >= 500:
                raise ApiError(f"HTTP {resp.status_code}")
            if resp.status_code >= 400:
                raise ApiError(f"HTTP {resp.status_code}: {resp.text[:200]}")
            records = resp.json()
            log.info("fetched %s records (since=%s, attempt %s)", len(records), since, attempt)
            return records
        except (requests.RequestException, ApiError) as exc:
            retryable = not (
                isinstance(exc, ApiError)
                and str(exc).startswith("HTTP 4")
                and "429" not in str(exc)
            )
            if not retryable or attempt == retries:
                raise
            wait = backoff_seconds * 2 ** (attempt - 1)
            log.warning("attempt %s failed (%s), retrying in %.0fs", attempt, exc, wait)
            time.sleep(wait)
    raise ApiError("unreachable")
