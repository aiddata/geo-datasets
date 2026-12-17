"""Read one VJ113A3 HDF5 tile, mask it and write it as a sinusoidal GeoTIFF."""

from pathlib import Path

import h5py
import numpy as np
import rasterio

from grid import SIN_CRS, TILE_PIXELS, parse_tile_hv, tile_transform

NDVI_LAYER = "1 km monthly NDVI"
RELIABILITY_LAYER = "1 km monthly pixel reliability"
# VJ113A3 pixel reliability rank: 0 Excellent, 1 Good, 2 Acceptable,
# 3 Marginal, 4 Pass, 5 Questionable, 6 Poor, 7 Cloud Shadow, 8 Snow/Ice,
# 9 Cloud, 10 Estimated, 11 LTAVG, -1 NODATA, -4 Water.
# Kept: everything except cloud shadow, snow/ice, cloud, no data and water.
KEEP_RELIABILITY = (0, 1, 2, 3, 4, 5, 6, 10, 11)


def find_layer(h5: h5py.File, suffix: str) -> h5py.Dataset:
    """The one dataset whose path ends with '/<suffix>'."""
    found = []
    h5.visititems(lambda name, obj: found.append(obj) if isinstance(obj, h5py.Dataset) and name.endswith("/" + suffix) else None)
    if len(found) != 1:
        raise KeyError(f"Expected one {suffix!r} layer, found {len(found)} in {h5.filename}")
    return found[0]


def _values(value) -> list:
    """HDF5 attributes arrive as arrays (often length 1); flatten to Python values."""
    return [v.item() for v in np.asarray(value).reshape(-1)]


def layer_attrs(ds: h5py.Dataset) -> dict:
    """fills (all of them), valid_range and scale from a layer's attributes."""
    attrs = ds.attrs
    lo, hi = _values(attrs["valid_range"])[:2]
    return {
        "fills": tuple(_values(attrs["_FillValue"])),
        "valid_range": (lo, hi),
        "scale": float(_values(attrs.get("scale_factor", 1.0))[0]),
    }


def mask_ndvi(raw, reliability, fills, valid_range, scale, keep=KEEP_RELIABILITY) -> np.ndarray:
    """Physical NDVI as float32, NaN where not usable.

    scale <= 1 multiplies (CF convention, e.g. 0.0001); scale > 1 divides
    (MODIS convention, e.g. 10000).
    """
    lo, hi = valid_range
    invalid = np.isin(raw, fills) | (raw < lo) | (raw > hi) | ~np.isin(reliability, keep)
    out = raw.astype("float32")
    out = out * np.float32(scale) if scale <= 1 else out / np.float32(scale)
    out[invalid] = np.nan
    return out


def read_tile(path: str | Path) -> np.ndarray:
    """Masked float32 NDVI for one tile."""
    with h5py.File(path, "r") as h5:
        ndvi = find_layer(h5, NDVI_LAYER)
        rel = find_layer(h5, RELIABILITY_LAYER)
        a = layer_attrs(ndvi)
        return mask_ndvi(ndvi[()], rel[()], a["fills"], a["valid_range"], a["scale"])


def write_tile_tif(array: np.ndarray, h: int, v: int, dst: str | Path) -> None:
    profile = {
        "driver": "GTiff", "width": TILE_PIXELS, "height": TILE_PIXELS, "count": 1,
        "dtype": "float32", "crs": SIN_CRS, "transform": tile_transform(h, v),
        "nodata": np.nan, "tiled": True, "blockxsize": 256, "blockysize": 256,
        "compress": "LZW", "predictor": 3,
    }
    with rasterio.open(dst, "w", **profile) as out:
        out.write(array.astype("float32"), 1)


def tile_to_tif(src: str | Path, dst: str | Path) -> None:
    """read_tile + write_tile_tif, with h/v from the source file name."""
    h, v = parse_tile_hv(Path(src).name)
    write_tile_tif(read_tile(src), h, v, dst)
