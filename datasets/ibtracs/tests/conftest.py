import sys
from pathlib import Path

import h5py
import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


def s1(values, width):
    """Strings -> null-padded |S1 array with a trailing char axis, like IBTrACS."""
    arr = np.array(values)
    flat = [np.frombuffer(str(v).encode().ljust(width, b"\0"), dtype="S1") for v in arr.ravel()]
    return np.stack(flat).reshape(arr.shape + (width,))


def make_nc(path, storms, n_times=6):
    """Write an IBTrACS-shaped NetCDF (via h5py) from a list of storm dicts.

    Each storm: sid, name, season, track_type, and per-point lists of equal
    length: lat, lon, iso_time, basin, nature, usa_wind, wmo_wind, usa_sshs.
    Points beyond a storm's length are fills.
    """
    n = len(storms)
    lat = np.full((n, n_times), -9999.0, "float32")
    lon = np.full((n, n_times), -9999.0, "float32")
    usa_wind = np.full((n, n_times), -9999, "int16")
    wmo_wind = np.full((n, n_times), -9999, "int16")
    sshs = np.full((n, n_times), -15, "int8")
    iso = [[""] * n_times for _ in range(n)]
    basin = [[""] * n_times for _ in range(n)]
    nature = [[""] * n_times for _ in range(n)]
    for i, s in enumerate(storms):
        k = len(s["lat"])
        lat[i, :k], lon[i, :k] = s["lat"], s["lon"]
        usa_wind[i, :k], wmo_wind[i, :k], sshs[i, :k] = s["usa_wind"], s["wmo_wind"], s["usa_sshs"]
        iso[i][:k], basin[i][:k], nature[i][:k] = s["iso_time"], s["basin"], s["nature"]
    with h5py.File(path, "w") as f:
        f["sid"] = s1([s["sid"] for s in storms], 13)
        f["name"] = s1([s["name"] for s in storms], 128)
        f["track_type"] = s1([s["track_type"] for s in storms], 19)
        f["season"] = np.array([s["season"] for s in storms], "int16")
        f["lat"], f["lon"] = lat, lon
        f["usa_wind"], f["wmo_wind"], f["usa_sshs"] = usa_wind, wmo_wind, sshs
        f["iso_time"] = s1(iso, 19)
        f["basin"] = s1(basin, 2)
        f["nature"] = s1(nature, 2)


def storm(sid="2005236N23285", season=2005, track_type="main", n=3, lon0=-80.0, **over):
    """A simple storm moving 1 degree NE every 6 hours from 2005-08-24 00:00."""
    times = (np.datetime64("2005-08-24T00:00") + np.arange(n) * np.timedelta64(6, "h"))
    d = {
        "sid": sid, "name": "KATRINA", "season": season, "track_type": track_type,
        "lat": [25.0 + i for i in range(n)], "lon": [lon0 + i for i in range(n)],
        "iso_time": [str(t).replace("T", " ") + ":00" for t in times],
        "basin": ["NA"] * n, "nature": ["TS"] * n,
        "usa_wind": [50 + 10 * i for i in range(n)], "wmo_wind": [-9999] * n,
        "usa_sshs": [0 + i for i in range(n)],
    }
    d.update(over)
    return d
