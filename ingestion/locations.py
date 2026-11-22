"""Build the location reference table from cited online sources.

1. Site coordinates: Wikipedia coordinates API for each chosen site (one source for all
   sites). A Wikipedia result is accepted only if it lies inside Qatar's boundary and
   within MAX_FALLBACK_DIFF_KM of the cited fallback coordinate; otherwise the fallback
   (Wikipedia infobox / Countries-States-Cities DB / UN/LOCODE record) is used and the
   reason is logged.
2. Boundary: Qatar municipalities (geoBoundaries gbOpen QAT ADM1, source: Qatar Open
   Data Portal, CC BY 4.0) downloaded from GitHub; the repo copy is the offline fallback.
3. Grid: a regular grid clipped to the official boundary.
Every point is tagged with municipality and distance to the coast. Raw API responses go
to bronze; the finished table goes to silver. Pure Python, no GIS libraries.
"""
import csv
import io
import json
import math
import os
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import requests

from ingestion.lake import BUCKET, s3_client

PROJECT = Path(os.environ.get("PROJECT_HOME", Path(__file__).resolve().parents[1]))
REF = PROJECT / "reference"
BOUNDARY_URL = ("https://media.githubusercontent.com/media/wmgeolab/geoBoundaries/main/"
                "releaseData/gbOpen/QAT/ADM1/geoBoundaries-QAT-ADM1.geojson")
WIKI_API = "https://en.wikipedia.org/w/api.php"
HEADERS = {"User-Agent": "DSAI5102-student-project/1.0 (UDST; educational use)"}
GRID_STEP = 0.25
COASTAL_KM = 5.0
LAND_BORDER_LAT = 24.76         # outline vertices south of this are mostly the Saudi land border
MAX_FALLBACK_DIFF_KM = 10.0
QATAR_BBOX = (24.4, 26.25, 50.7, 51.75)  # lat_min, lat_max, lon_min, lon_max

FIELDS = ["point_id", "name", "point_type", "sector", "lat", "lon", "municipality",
          "dist_to_coast_km", "coastal_inland", "coord_source", "coord_source_url"]


# ---------- geometry helpers ----------
def _in_ring(x, y, ring):
    c, j = False, len(ring) - 1
    for i in range(len(ring)):
        xi, yi = ring[i][:2]
        xj, yj = ring[j][:2]
        if (yi > y) != (yj > y) and x < (xj - xi) * (y - yi) / (yj - yi) + xi:
            c = not c
        j = i
    return c


def _in_polygon(x, y, poly):
    return _in_ring(x, y, poly[0]) and not any(_in_ring(x, y, h) for h in poly[1:])


def haversine_km(lat1, lon1, lat2, lon2):
    p = math.pi / 180
    a = (math.sin((lat2 - lat1) * p / 2) ** 2
         + math.cos(lat1 * p) * math.cos(lat2 * p) * math.sin((lon2 - lon1) * p / 2) ** 2)
    return 12742 * math.asin(math.sqrt(a))


def parse_municipalities(geojson: dict):
    munis = []
    for f in geojson["features"]:
        g = f["geometry"]
        polys = g["coordinates"] if g["type"] == "MultiPolygon" else [g["coordinates"]]
        munis.append((f["properties"]["shapeName"], polys))
    return munis


def municipality_of(lat, lon, munis):
    for name, polys in munis:
        if any(_in_polygon(lon, lat, p) for p in polys):
            return name
    return None


def coast_vertices(munis):
    """Vertices of the national outline (edges shared by two municipalities cancel out)."""
    edges = Counter()
    for _, polys in munis:
        for p in polys:
            ring = [tuple(round(v, 6) for v in pt[:2]) for pt in p[0]]
            for a, b in zip(ring, ring[1:]):
                edges[tuple(sorted((a, b)))] += 1
    pts = {pt for e, n in edges.items() if n == 1 for pt in e}
    return [(lat, lon) for lon, lat in pts if lat >= LAND_BORDER_LAT]


def nearest_km(lat, lon, verts):
    return min(haversine_km(lat, lon, a, b) for a, b in verts)


# ---------- sources ----------
def fetch_boundary() -> tuple[dict, str]:
    try:
        r = requests.get(BOUNDARY_URL, headers=HEADERS, timeout=120)
        r.raise_for_status()
        return r.json(), BOUNDARY_URL
    except Exception:  # offline fallback: the copy committed in the repo
        local = REF / "boundaries" / "geoBoundaries-QAT-ADM1.geojson"
        return json.loads(local.read_text(encoding="utf-8")), f"repo copy: {local.name}"


def fetch_wikipedia_coords(titles: list[str]) -> dict:
    """{requested title: (lat, lon, page url) or None}. Follows redirects."""
    out = {t: None for t in titles}
    raw_pages = []
    for i in range(0, len(titles), 20):
        batch = titles[i:i + 20]
        r = requests.get(WIKI_API, headers=HEADERS, timeout=60, params={
            "action": "query", "prop": "coordinates|info", "inprop": "url", "redirects": 1, "colimit": "max",
            "format": "json", "titles": "|".join(batch)})
        r.raise_for_status()
        q = r.json().get("query", {})
        raw_pages.append(q)
        alias = {}
        for kind in ("normalized", "redirects"):
            for m in q.get(kind, []):
                alias[m["to"]] = alias.get(m["from"], m["from"])
        for page in q.get("pages", {}).values():
            requested = alias.get(page.get("title"), page.get("title"))
            # walk the alias chain back to the title we asked for
            while requested not in out and requested in alias:
                requested = alias[requested]
            if requested in out and page.get("coordinates"):
                c = page["coordinates"][0]
                out[requested] = (float(c["lat"]), float(c["lon"]), page.get("fullurl"))
    return out, raw_pages


def _inside_bbox(lat, lon):
    a, b, c, d = QATAR_BBOX
    return a <= lat <= b and c <= lon <= d


# ---------- build ----------
def build_locations() -> tuple[list[dict], dict]:
    sites = list(csv.DictReader((REF / "site_selection.csv").open(encoding="utf-8")))
    boundary, boundary_src = fetch_boundary()
    munis = parse_municipalities(boundary)
    verts = coast_vertices(munis)
    try:
        wiki, wiki_raw = fetch_wikipedia_coords([s["wiki_title"] for s in sites])
    except Exception as e:  # Wikipedia unreachable: every site uses its cited fallback
        wiki, wiki_raw = {s["wiki_title"]: None for s in sites}, [{"error": str(e)}]

    rows, decisions = [], []
    for s in sites:
        flat, flon = float(s["fallback_lat"]), float(s["fallback_lon"])
        w = wiki.get(s["wiki_title"])
        lat, lon, src, url, reason = flat, flon, s["fallback_source"], s["fallback_url"], "no Wikipedia coordinates"
        if w:
            wlat, wlon, wurl = w
            diff = haversine_km(wlat, wlon, flat, flon)
            if not _inside_bbox(wlat, wlon):
                reason = f"Wikipedia point outside Qatar boundary ({wlat},{wlon})"
            elif diff > MAX_FALLBACK_DIFF_KM:
                reason = f"Wikipedia point {diff:.1f} km from cited fallback"
            else:
                lat, lon, src, url, reason = wlat, wlon, "Wikipedia coordinates API", wurl, f"accepted ({diff:.1f} km from fallback)"
        decisions.append({"site_id": s["site_id"], "wiki_title": s["wiki_title"], "decision": reason})
        d = nearest_km(lat, lon, verts)
        rows.append(dict(point_id=s["site_id"], name=s["name"], point_type="site", sector=s["sector"],
                         lat=round(lat, 5), lon=round(lon, 5),
                         municipality=municipality_of(lat, lon, munis) or "coast/edge",
                         dist_to_coast_km=round(d, 1), coastal_inland="coastal" if d <= COASTAL_KM else "inland",
                         coord_source=src, coord_source_url=url))

    k, lat = 0, 24.50
    while lat <= 26.20:
        lon = 50.75
        while lon <= 51.70:
            m = municipality_of(lat, lon, munis)
            if m:
                k += 1
                d = nearest_km(lat, lon, verts)
                rows.append(dict(point_id=f"G{k:02d}", name=f"Grid {lat:.2f}N {lon:.2f}E", point_type="grid",
                                 sector="grid", lat=round(lat, 2), lon=round(lon, 2), municipality=m,
                                 dist_to_coast_km=round(d, 1), coastal_inland="coastal" if d <= COASTAL_KM else "inland",
                                 coord_source="0.25 deg grid clipped to geoBoundaries QAT ADM1",
                                 coord_source_url="https://www.geoboundaries.org/"))
            lon = round(lon + GRID_STEP, 4)
        lat = round(lat + GRID_STEP, 4)

    raw = {"fetched_at_utc": datetime.now(timezone.utc).isoformat(), "boundary_source": boundary_src,
           "wikipedia_responses": wiki_raw, "site_decisions": decisions}
    return rows, {"raw": raw, "boundary": boundary}


def write_locations_to_lake(rows: list[dict], extras: dict) -> dict:
    s3 = s3_client()
    s3.put_object(Bucket=BUCKET, Key="bronze/reference/wikipedia_coordinates.json",
                  Body=json.dumps(extras["raw"], indent=1).encode())
    s3.put_object(Bucket=BUCKET, Key="bronze/reference/geoBoundaries-QAT-ADM1.geojson",
                  Body=json.dumps(extras["boundary"]).encode())
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=FIELDS)
    w.writeheader()
    w.writerows(rows)
    s3.put_object(Bucket=BUCKET, Key="silver/reference/locations.csv", Body=buf.getvalue().encode())
    return {"points": len(rows), "sites": sum(r["point_type"] == "site" for r in rows),
            "wikipedia_accepted": sum(r["coord_source"] == "Wikipedia coordinates API" for r in rows),
            "decisions": extras["raw"]["site_decisions"]}


def read_locations_from_lake() -> list[dict]:
    body = s3_client().get_object(Bucket=BUCKET, Key="silver/reference/locations.csv")["Body"].read().decode()
    return list(csv.DictReader(io.StringIO(body)))
