import hashlib
import json
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path

import oracledb
import requests

SOURCE = "open-meteo"
URL = "https://api.open-meteo.com/v1/forecast"
PARAMS = {
    "latitude": 48.85,
    "longitude": 2.35,
    "hourly": "temperature_2m,wind_speed_10m",
    "forecast_days": 7,
    "timezone": "Europe/Paris",
}

# Lit .env sans installer de bibliothèque supplémentaire.
env_file = Path(__file__).with_name(".env")
if env_file.exists():
    for line in env_file.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip().strip("\"'"))

DB = {
    "user": os.environ.get("DB_USER", "staging"),
    "password": os.environ.get("DB_PASSWORD", "staging"),
    "dsn": os.environ.get("DB_DSN", "localhost:1521/FREEPDB1"),
}


def fetch():
    """Renvoie les prévisions sous forme d'une liste d'observations horaires."""
    response = requests.get(URL, params=PARAMS, timeout=30)
    response.raise_for_status()

    hourly = response.json()["hourly"]
    return [
        {
            "time": timestamp,
            "temperature_2m": temperature,
            "wind_speed_10m": wind,
        }
        for timestamp, temperature, wind in zip(
            hourly["time"],
            hourly["temperature_2m"],
            hourly["wind_speed_10m"],
        )
    ]


def store(items, run_id):
    """Insère chaque observation et compte les doublons détectés par Oracle."""
    inserted = 0
    duplicates = 0

    sql = (
        "INSERT INTO openmeteo_raw "
        "(source, endpoint, external_id, run_id, payload, payload_hash) "
        "VALUES (:1, :2, :3, :4, :5, :6)"
    )

    with oracledb.connect(**DB) as conn:
        with conn.cursor() as cursor:
            for item in items:
                raw = json.dumps(item, sort_keys=True, separators=(",", ":"))
                payload_hash = hashlib.sha256(
                    raw.encode("utf-8")
                ).hexdigest()

                try:
                    cursor.execute(
                        sql,
                        [
                            SOURCE,
                            URL,
                            item["time"],
                            run_id,
                            raw,
                            payload_hash,
                        ],
                    )
                    inserted += 1
                except oracledb.IntegrityError as exc:
                    if "ORA-00001" in str(exc):
                        duplicates += 1
                    else:
                        raise

        conn.commit()

    return inserted, duplicates


if __name__ == "__main__":
    run_id = (
        f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S}"
        f"-{uuid.uuid4().hex[:8]}"
    )
    inserted, duplicates = store(fetch(), run_id)
    print(
        f"run {run_id} : "
        f"{inserted} insérées, {duplicates} doublons"
    )