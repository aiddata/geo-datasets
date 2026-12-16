"""Pure helpers for SPEIbase NetCDF files (time axis, grid, orientation)."""

from datetime import date, timedelta

import numpy as np
import rasterio
from rasterio.transform import from_origin

EPOCH = date(1900, 1, 1)          # "days since 1900-1-1"
FILL_THRESHOLD = 1e29             # _FillValue is 1e30
TRANSFORM = from_origin(-180, 90, 0.5, 0.5)
WIDTH, HEIGHT = 720, 360


def decode_months(days, start=(1901, 1)) -> list[tuple[int, int]]:
    """(year, month) per time step. Values are mid-month, so only year/month are used.

    Raises ValueError unless the steps are consecutive months beginning at `start`.
    """
    months = []
    for d in days:
        dt = EPOCH + timedelta(days=float(d))
        months.append((dt.year, dt.month))
    if not months or months[0] != tuple(start):
        raise ValueError(f"time axis starts at {months[:1]}, expected {start}")
    for (y0, m0), (y1, m1) in zip(months, months[1:]):
        if (y1 * 12 + m1) - (y0 * 12 + m0) != 1:
            raise ValueError(f"time axis is not consecutive months at {y0}-{m0:02d} -> {y1}-{m1:02d}")
    return months


def check_grid(lat, lon) -> None:
    """The 0.5 degree global grid, latitude ascending (south first) as in SPEIbase."""
    lat, lon = np.asarray(lat), np.asarray(lon)
    ok = (len(lat) == HEIGHT and len(lon) == WIDTH
          and np.allclose(lat, np.arange(-89.75, 90, 0.5))
          and np.allclose(lon, np.arange(-179.75, 180, 0.5)))
    if not ok:
        raise ValueError(f"unexpected grid: lat {lat[:2]}..{lat[-1:]} ({len(lat)}), lon {lon[:2]}..{lon[-1:]} ({len(lon)})")


def north_up(grid) -> np.ndarray:
    """Flip a south-first (lat, lon) slice to north-up float32; fill values become NaN."""
    a = np.asarray(grid, dtype="float32")[::-1].copy()
    with np.errstate(invalid="ignore"):
        a[np.abs(a) >= FILL_THRESHOLD] = np.nan
    return a


def write_gtiff(array, dst) -> None:
    profile = {"driver": "GTiff", "width": WIDTH, "height": HEIGHT, "count": 1,
               "dtype": "float32", "crs": "EPSG:4326", "transform": TRANSFORM,
               "nodata": np.nan, "compress": "LZW", "predictor": 3}
    with rasterio.open(dst, "w", **profile) as out:
        out.write(np.asarray(array, dtype="float32"), 1)
