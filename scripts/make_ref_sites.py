"""Generate dbt/heat/seeds/ref_sites.csv: named sites + a regular grid over mainland Qatar.

The land outline below is a rough hand-drawn polygon (approximate). Check grid points
near the coast on a map. Change STEP to 0.1 for a denser grid.
"""
import csv
from pathlib import Path

STEP = 0.25
OUT = Path(__file__).resolve().parents[1] / "dbt" / "heat" / "seeds" / "ref_sites.csv"

# (lon, lat), approximate outline of mainland Qatar
POLY = [(50.80, 24.75), (50.75, 25.00), (50.78, 25.45), (50.85, 25.62), (51.02, 25.98),
        (51.20, 26.15), (51.35, 26.10), (51.57, 25.92), (51.52, 25.70), (51.53, 25.45),
        (51.53, 25.29), (51.62, 25.15), (51.57, 24.98), (51.50, 24.75), (51.30, 24.62),
        (51.00, 24.58), (50.85, 24.65)]

# Coordinates are approximate: verify each on a map before the backfill.
SITES = [
    ("S01", "Ras Laffan Industrial City", 25.90, 51.53, "coastal", "energy (LNG, petrochemicals)"),
    ("S02", "Mesaieed Industrial City", 24.95, 51.57, "coastal", "energy and industry"),
    ("S03", "Dukhan", 25.42, 50.79, "coastal", "energy (onshore oil field)"),
    ("S04", "Doha Industrial Area", 25.20, 51.43, "inland", "construction and industry"),
    ("S05", "Lusail", 25.42, 51.49, "coastal", "construction"),
    ("S06", "Al Khor", 25.68, 51.50, "coastal", "construction"),
    ("S07", "Al Wakrah", 25.17, 51.60, "coastal", "construction"),
    ("S08", "Hamad Port", 25.01, 51.61, "coastal", "port and logistics"),
    ("S09", "Umm Bab", 25.21, 50.80, "coastal", "industry (cement)"),
    ("S10", "Abu Samra", 24.75, 50.84, "inland", "border crossing"),
]


def inside(x, y):
    c, j = False, len(POLY) - 1
    for i, (xi, yi) in enumerate(POLY):
        xj, yj = POLY[j]
        if (yi > y) != (yj > y) and x < (xj - xi) * (y - yi) / (yj - yi) + xi:
            c = not c
        j = i
    return c


def main():
    rows = [dict(point_id=p, name=n, point_type="site", lat=la, lon=lo, coastal_inland=c, sector=s)
            for p, n, la, lo, c, s in SITES]
    k, lat = 0, 24.75
    while lat <= 26.01:
        lon = 50.75
        while lon <= 51.76:
            if inside(lon, lat):
                k += 1
                rows.append(dict(point_id=f"G{k:02d}", name=f"Grid {lat:.2f}N {lon:.2f}E", point_type="grid",
                                 lat=round(lat, 2), lon=round(lon, 2), coastal_inland="", sector="grid"))
            lon += STEP
        lat += STEP
    with OUT.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    print(f"wrote {len(rows)} points ({k} grid) to {OUT}")


if __name__ == "__main__":
    main()
