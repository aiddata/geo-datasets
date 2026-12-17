"""IBTrACS track segments: pure helpers (no I/O apart from read_storms)."""

import geopandas as gpd
import h5py
import numpy as np
import pandas as pd
from shapely.geometry import LineString, MultiLineString

FILL = -9999
SSHS_FILL = -15
SSHS_UNKNOWN = -5
COLUMNS = ["sid", "name", "season", "year", "month", "basin", "nature",
           "wind_kt", "category", "hours", "max_category_storm"]


def chars(a) -> np.ndarray:
    """A |S1 array with a trailing char axis -> stripped str array (one axis fewer)."""
    a = np.ascontiguousarray(a)
    return np.char.strip(np.char.decode(a.view(f"S{a.shape[-1]}")[..., 0]))


def wrap_lon(lon) -> np.ndarray:
    """Longitudes to [-180, 180). IBTrACS has values up to ~267."""
    return ((np.asarray(lon, dtype="float64") + 180.0) % 360.0) - 180.0


def segment_geometry(lon0, lat0, lon1, lat1):
    """Line between two wrapped points; split in two at +/-180 when it crosses it."""
    if abs(lon1 - lon0) <= 180:
        return LineString([(lon0, lat0), (lon1, lat1)])
    side = 180.0 if lon0 > 0 else -180.0
    lon1_unwrapped = lon1 + 2 * side
    t = (side - lon0) / (lon1_unwrapped - lon0)
    if t >= 1:  # the end point is on the line (an original 180 wrapped to -180)
        return LineString([(lon0, lat0), (side, lat1)])
    if t <= 0:  # the start point is on the line
        return LineString([(-side, lat0), (lon1, lat1)])
    lat_c = lat0 + t * (lat1 - lat0)
    return MultiLineString([[(lon0, lat0), (side, lat_c)], [(-side, lat_c), (lon1, lat1)]])


def as_points(d) -> dict:
    """Normalise a storm dict of lists (tests) or arrays (read_storms) to arrays."""
    return {
        "sid": d["sid"], "name": d["name"], "season": int(d["season"]),
        "lat": np.asarray(d["lat"], "float64"), "lon": np.asarray(d["lon"], "float64"),
        "time": np.char.replace(np.asarray(d["iso_time"], dtype=str), " ", "T").astype("datetime64[s]"),
        "basin": np.asarray(d["basin"], dtype=str), "nature": np.asarray(d["nature"], dtype=str),
        "usa_wind": np.asarray(d["usa_wind"], "int32"), "wmo_wind": np.asarray(d["wmo_wind"], "int32"),
        "usa_sshs": np.asarray(d["usa_sshs"], "int32"),
    }


def storm_segments(s) -> list[dict]:
    """One row per consecutive pair of points; the start point's properties apply."""
    n = len(s["lat"])
    if n < 2:
        return []
    lon = wrap_lon(s["lon"])
    category = np.where(s["usa_sshs"] == SSHS_FILL, SSHS_UNKNOWN, s["usa_sshs"])
    hours = np.diff(s["time"]) / np.timedelta64(1, "h")
    years = s["time"].astype("datetime64[Y]").astype(int) + 1970
    months = s["time"].astype("datetime64[M]").astype(int) % 12 + 1
    max_category = int(category.max())
    rows = []
    for i in range(n - 1):
        wind = s["usa_wind"][i] if s["usa_wind"][i] >= 0 else s["wmo_wind"][i]
        rows.append({
            "sid": s["sid"], "name": s["name"], "season": s["season"],
            "year": int(years[i]), "month": int(months[i]),
            "basin": str(s["basin"][i]), "nature": str(s["nature"][i]),
            "wind_kt": int(wind) if wind >= 0 else None,
            "category": int(category[i]), "hours": float(hours[i]),
            "max_category_storm": max_category,
            "geometry": segment_geometry(lon[i], s["lat"][i], lon[i + 1], s["lat"][i + 1]),
        })
    return rows


def build_segments(storms) -> gpd.GeoDataFrame:
    rows = [r for s in storms for r in storm_segments(s)]
    gdf = gpd.GeoDataFrame(rows, columns=COLUMNS + ["geometry"], geometry="geometry", crs="EPSG:4326")
    gdf["wind_kt"] = pd.array(gdf["wind_kt"].tolist(), dtype="Int32")
    return gdf


def read_storms(path, start_season: int):
    """Yield point arrays (as_points form) for main-track storms with season >= start_season."""
    with h5py.File(path, "r") as f:
        season = f["season"][()]
        keep = np.flatnonzero((season >= start_season) & (chars(f["track_type"][()]) == "main"))
        sid, name = chars(f["sid"][()]), chars(f["name"][()])
        lat, lon = f["lat"][()], f["lon"][()]
        usa_wind, wmo_wind, sshs = f["usa_wind"][()], f["wmo_wind"][()], f["usa_sshs"][()]
        iso, basin, nature = f["iso_time"][()], f["basin"][()], f["nature"][()]
    for i in keep:
        iso_i = chars(iso[i])
        valid = (lat[i] > FILL + 1) & (lon[i] > FILL + 1) & (iso_i != "")
        yield as_points({
            "sid": str(sid[i]), "name": str(name[i]), "season": int(season[i]),
            "lat": lat[i][valid], "lon": lon[i][valid], "iso_time": iso_i[valid],
            "basin": chars(basin[i])[valid], "nature": chars(nature[i])[valid],
            "usa_wind": usa_wind[i][valid], "wmo_wind": wmo_wind[i][valid],
            "usa_sshs": sshs[i][valid],
        })
