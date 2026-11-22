"""Open-Meteo client: retries with backoff, polite throttling, free or paid endpoint.

If OPEN_METEO_API_KEY is set (Professional plan) requests go to the customer servers,
which have no daily/hourly limits. Without a key the free servers are used and calls
are throttled. The key is read from the environment only and never written to the lake.
"""
import os
import time

import requests

API_KEY = os.environ.get("OPEN_METEO_API_KEY", "").strip()
PAID = bool(API_KEY)
ARCHIVE_URL = ("https://customer-archive-api.open-meteo.com/v1/archive" if PAID
               else "https://archive-api.open-meteo.com/v1/archive")
FORECAST_URL = ("https://customer-api.open-meteo.com/v1/forecast" if PAID
                else "https://api.open-meteo.com/v1/forecast")

# The four WBGT inputs plus dew point (cross-check for humidity)
HOURLY_VARS = ["temperature_2m", "relative_humidity_2m", "dew_point_2m",
               "shortwave_radiation", "wind_speed_10m"]
FREE_THROTTLE_S = 1.0


def _get(url: str, params: dict, retries: int = 5) -> dict:
    full = dict(params)
    if PAID:
        full["apikey"] = API_KEY
    for attempt in range(retries):
        try:
            r = requests.get(url, params=full, timeout=180)
        except requests.RequestException:
            time.sleep(5 * 2 ** attempt)
            continue
        if r.status_code == 200:
            if not PAID:
                time.sleep(FREE_THROTTLE_S)
            return r.json()
        if r.status_code == 429:          # rate limited: wait and retry
            time.sleep(60)
            continue
        if r.status_code >= 500:
            time.sleep(5 * 2 ** attempt)
            continue
        raise RuntimeError(f"Open-Meteo {r.status_code}: {r.text[:300]}")
    raise RuntimeError(f"Open-Meteo failed after {retries} attempts: {url}")


def archive(lat: float, lon: float, start_date: str, end_date: str) -> tuple[dict, dict]:
    """Hourly reanalysis (ERA5) in UTC. Returns (response, params-without-key)."""
    params = {"latitude": lat, "longitude": lon, "start_date": start_date, "end_date": end_date,
              "hourly": ",".join(HOURLY_VARS), "timezone": "GMT", "wind_speed_unit": "ms"}
    return _get(ARCHIVE_URL, params), params


def forecast(lat: float, lon: float, days: int = 7) -> tuple[dict, dict]:
    """Hourly forecast for the next `days` days in UTC."""
    params = {"latitude": lat, "longitude": lon, "forecast_days": days,
              "hourly": ",".join(HOURLY_VARS), "timezone": "GMT", "wind_speed_unit": "ms"}
    return _get(FORECAST_URL, params), params
