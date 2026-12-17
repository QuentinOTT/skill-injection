import responses

from ingest.meteo_hourly import OPENMETEO_FORECAST_URL, fetch_day_hourly, validate_hourly_items


@responses.activate
def test_fetch_day_hourly():
    times = [f"2026-12-10T{h:02d}:00" for h in range(24)]
    temps = [10.0 + (h % 5) for h in range(24)]
    winds = [5.0 + (h % 3) for h in range(24)]

    responses.add(
        responses.GET,
        OPENMETEO_FORECAST_URL,
        json={"hourly": {"time": times, "temperature_2m": temps, "wind_speed_10m": winds}},
        status=200,
    )

    items = fetch_day_hourly({"nom": "Paris", "lat": 48.85, "lon": 2.35}, "2026-12-10")
    assert len(items) == 24
    assert items[0]["id"] == "Paris_2026-12-10T00:00"


def test_validate_hourly_items():
    raw = [
        {"id": "Paris_1", "lieu": "Paris", "time": "2026-12-10T00:00", "temperature_2m": 12.5, "wind_speed_10m": 10.0},
        {"id": "Paris_2", "lieu": "Paris", "time": "2026-12-10T01:00", "temperature_2m": 999.0, "wind_speed_10m": 10.0},
        {"id": "Paris_3", "lieu": "Paris", "time": "2026-12-10T02:00", "temperature_2m": 12.0, "wind_speed_10m": -5.0},
    ]
    valid = validate_hourly_items(raw)
    assert len(valid) == 1
    assert valid[0]["id"] == "Paris_1"
