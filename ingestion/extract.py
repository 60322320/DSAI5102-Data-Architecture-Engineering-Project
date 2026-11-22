"""Extract Open-Meteo data into the bronze layer of the lake.

Bronze objects are the raw API responses, wrapped with metadata (what, where, when,
request parameters without the API key). Object keys are deterministic, so re-running
an extract overwrites the same object: idempotent. Completed past years are skipped
unless force=True, which makes an interrupted backfill resumable.
"""
import json
from datetime import date, datetime, timedelta, timezone

from botocore.exceptions import ClientError

from ingestion import openmeteo
from ingestion.lake import BUCKET, s3_client

ARCHIVE_LAG_DAYS = 7   # ERA5-based archive lags real time by several days


def _exists(s3, key: str) -> bool:
    try:
        s3.head_object(Bucket=BUCKET, Key=key)
        return True
    except ClientError:
        return False


def _put(s3, key: str, meta: dict, data: dict) -> None:
    body = json.dumps({"meta": meta, "data": data}, separators=(",", ":")).encode()
    s3.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json")


def archive_key(point_id: str, year: int) -> str:
    return f"bronze/archive/point_id={point_id}/year={year}/data.json"


def extract_archive_year(point: dict, year: int, force: bool = False) -> dict:
    s3 = s3_client()
    today = date.today()
    key = archive_key(point["point_id"], year)
    complete_year = year < (today - timedelta(days=ARCHIVE_LAG_DAYS)).year
    if complete_year and not force and _exists(s3, key):
        return {"point_id": point["point_id"], "year": year, "status": "skipped (exists)", "hours": 0}
    end = min(date(year, 12, 31), today - timedelta(days=ARCHIVE_LAG_DAYS))
    data, params = openmeteo.archive(float(point["lat"]), float(point["lon"]), f"{year}-01-01", end.isoformat())
    hours = len(data.get("hourly", {}).get("time", []))
    meta = {"source": "open-meteo archive (ERA5)", "endpoint": openmeteo.ARCHIVE_URL.replace("customer-", ""),
            "point_id": point["point_id"], "year": year, "params": params,
            "fetched_at_utc": datetime.now(timezone.utc).isoformat(), "hours": hours}
    _put(s3, key, meta, data)
    return {"point_id": point["point_id"], "year": year, "status": "fetched", "hours": hours}


def extract_archive_point(point: dict, years: list[int], force: bool = False) -> dict:
    results = [extract_archive_year(point, y, force) for y in years]
    return {"point_id": point["point_id"],
            "fetched": sum(r["status"] == "fetched" for r in results),
            "skipped": sum(r["status"].startswith("skipped") for r in results),
            "hours": sum(r["hours"] for r in results)}


def extract_forecast(point: dict, issue_date: str) -> dict:
    s3 = s3_client()
    data, params = openmeteo.forecast(float(point["lat"]), float(point["lon"]), days=7)
    hours = len(data.get("hourly", {}).get("time", []))
    key = f"bronze/forecast/issue_date={issue_date}/point_id={point['point_id']}/data.json"
    meta = {"source": "open-meteo forecast", "endpoint": openmeteo.FORECAST_URL.replace("customer-", ""),
            "point_id": point["point_id"], "issue_date": issue_date, "params": params,
            "fetched_at_utc": datetime.now(timezone.utc).isoformat(), "hours": hours}
    _put(s3, key, meta, data)
    return {"point_id": point["point_id"], "issue_date": issue_date, "hours": hours}
