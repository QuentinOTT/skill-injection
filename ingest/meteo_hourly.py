from ingest.http import get_with_retry
from ingest.store import store_page

OPENMETEO_FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
SOURCE_NAME = "open-meteo-hourly"
STAGING_TABLE = "openmeteo_raw"


def fetch_day_hourly(lieu, target_date, session=None, timeout=30.0):
    params = {
        "latitude": lieu["lat"],
        "longitude": lieu["lon"],
        "hourly": "temperature_2m,wind_speed_10m",
        "start_date": target_date,
        "end_date": target_date,
        "timezone": "UTC",
    }
    resp = get_with_retry(OPENMETEO_FORECAST_URL, params=params, timeout=timeout, session=session)
    hourly = resp.json().get("hourly", {})

    items = []
    for ts, temp, wind in zip(
        hourly.get("time", []),
        hourly.get("temperature_2m", []),
        hourly.get("wind_speed_10m", []),
    ):
        items.append(
            {
                "id": f"{lieu['nom']}_{ts}",
                "lieu": lieu["nom"],
                "time": ts,
                "temperature_2m": temp,
                "wind_speed_10m": wind,
            }
        )
    return items


def validate_hourly_items(items):
    valid = []
    for item in items:
        if not item.get("lieu") or not item.get("time"):
            continue
        temp = item.get("temperature_2m")
        wind = item.get("wind_speed_10m")
        if temp is not None and not (-90.0 <= float(temp) <= 70.0):
            continue
        if wind is not None and not (0.0 <= float(wind) <= 400.0):
            continue
        valid.append(item)
    return valid


def load_hourly_staging(conn, items, run_id):
    inserted, duplicates = store_page(
        conn,
        table=STAGING_TABLE,
        source=SOURCE_NAME,
        endpoint=OPENMETEO_FORECAST_URL,
        items=items,
        run_id=run_id,
        id_field="id",
    )
    return {"inseres": inserted, "doublons": duplicates}


MERGE_METEO_INTEGRATION_SQL = """
MERGE INTO meteo_hourly t
USING (
    SELECT lieu, horodatage, temperature_2m, wind_speed_10m, payload_hash
    FROM (
        SELECT
            JSON_VALUE(payload, '$.lieu') AS lieu,
            TO_TIMESTAMP(JSON_VALUE(payload, '$.time'), 'YYYY-MM-DD"T"HH24:MI') AS horodatage,
            JSON_VALUE(payload, '$.temperature_2m' RETURNING NUMBER(6, 2)) AS temperature_2m,
            JSON_VALUE(payload, '$.wind_speed_10m' RETURNING NUMBER(6, 2)) AS wind_speed_10m,
            payload_hash,
            ROW_NUMBER() OVER (
                PARTITION BY JSON_VALUE(payload, '$.lieu'), JSON_VALUE(payload, '$.time')
                ORDER BY ingested_at DESC, id DESC
            ) AS rn
        FROM staging.openmeteo_raw
        WHERE source = 'open-meteo-hourly'
          AND JSON_VALUE(payload, '$.lieu') IS NOT NULL
    )
    WHERE rn = 1
) s
ON (t.lieu = s.lieu AND t.horodatage = s.horodatage)
WHEN MATCHED THEN
    UPDATE SET
        t.temperature_2m = s.temperature_2m,
        t.wind_speed_10m = s.wind_speed_10m,
        t.source_payload_hash = s.payload_hash,
        t.loaded_at = SYSTIMESTAMP
    WHERE t.source_payload_hash <> s.payload_hash
WHEN NOT MATCHED THEN
    INSERT (lieu, horodatage, temperature_2m, wind_speed_10m, source_payload_hash, loaded_at)
    VALUES (s.lieu, s.horodatage, s.temperature_2m, s.wind_speed_10m, s.payload_hash, SYSTIMESTAMP)
"""


MERGE_METEO_MART_SQL = """
MERGE INTO temperature_jour t
USING (
    SELECT
        TRUNC(horodatage) AS jour,
        lieu,
        COUNT(*) AS nb_mesures,
        ROUND(MIN(temperature_2m), 2) AS temp_min,
        ROUND(AVG(temperature_2m), 2) AS temp_moy,
        ROUND(MAX(temperature_2m), 2) AS temp_max,
        ROUND(AVG(wind_speed_10m), 2) AS vent_moy
    FROM integration.meteo_hourly
    GROUP BY TRUNC(horodatage), lieu
) s
ON (t.jour = s.jour AND t.lieu = s.lieu)
WHEN MATCHED THEN
    UPDATE SET
        t.nb_mesures = s.nb_mesures,
        t.temp_min = s.temp_min,
        t.temp_moy = s.temp_moy,
        t.temp_max = s.temp_max,
        t.vent_moy = s.vent_moy,
        t.updated_at = SYSTIMESTAMP
    WHERE t.nb_mesures <> s.nb_mesures
       OR NVL(t.temp_min, -999) <> NVL(s.temp_min, -999)
       OR NVL(t.temp_moy, -999) <> NVL(s.temp_moy, -999)
       OR NVL(t.temp_max, -999) <> NVL(s.temp_max, -999)
       OR NVL(t.vent_moy, -999) <> NVL(s.vent_moy, -999)
WHEN NOT MATCHED THEN
    INSERT (jour, lieu, nb_mesures, temp_min, temp_moy, temp_max, vent_moy, updated_at)
    VALUES (s.jour, s.lieu, s.nb_mesures, s.temp_min, s.temp_moy, s.temp_max, s.vent_moy, SYSTIMESTAMP)
"""


def transform_meteo_integration(conn):
    with conn.cursor() as cur:
        cur.execute(MERGE_METEO_INTEGRATION_SQL)
        changed = cur.rowcount
    conn.commit()
    return changed


def build_meteo_mart(conn):
    with conn.cursor() as cur:
        cur.execute(MERGE_METEO_MART_SQL)
        changed = cur.rowcount
    conn.commit()
    return changed
