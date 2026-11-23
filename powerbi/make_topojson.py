"""Convert the official geoBoundaries Qatar ADM1 GeoJSON into TopoJSON for the Power BI Shape Map visual.
Each ring becomes its own arc (no shared-border topology needed for display)."""
import json, pathlib
root = pathlib.Path(__file__).resolve().parents[1]
src = root / "reference/boundaries/geoBoundaries-QAT-ADM1.geojson"
dst = root / "powerbi/qatar_municipalities.topojson"
g = json.loads(src.read_text())
arcs, geoms = [], []
def ring_to_arc(ring):
    pts = [[round(x, 4), round(y, 4)] for x, y in reversed(ring)]  # d3 expects clockwise exteriors (GeoJSON is CCW)
    dedup = [pts[0]] + [p for i, p in enumerate(pts[1:], 1) if p != pts[i - 1]]
    arcs.append(dedup)
    return len(arcs) - 1
for f in g["features"]:
    geom = f["geometry"]
    polys = [geom["coordinates"]] if geom["type"] == "Polygon" else geom["coordinates"]
    out = [[[ring_to_arc(r)] for r in poly] for poly in polys]  # polygon -> rings -> arc indices
    geoms.append({"type": "MultiPolygon", "arcs": out,
                  "properties": {"name": f["properties"]["shapeName"], "iso": f["properties"]["shapeISO"]}})
topo = {"type": "Topology", "objects": {"municipalities": {"type": "GeometryCollection", "geometries": geoms}},
        "arcs": arcs}
dst.write_text(json.dumps(topo, separators=(",", ":")))
print(dst, dst.stat().st_size, "bytes,", len(geoms), "municipalities")
