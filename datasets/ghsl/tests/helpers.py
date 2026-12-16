"""Synthetic GHSL-like rasters: 30 arc-second WGS84 GeoTIFFs, zipped like the JRC downloads."""

import zipfile
from pathlib import Path

import numpy as np
import rasterio
from rasterio.transform import from_origin

CELL = 1 / 120
TRANSFORM = from_origin(-180.0, 89.1, CELL, CELL)


def write_tif(path: Path, array: np.ndarray, nodata=None, transform=TRANSFORM, crs="EPSG:4326"):
    path.parent.mkdir(parents=True, exist_ok=True)
    profile = {"driver": "GTiff", "width": array.shape[1], "height": array.shape[0], "count": 1,
               "dtype": array.dtype.name, "crs": crs, "transform": transform, "nodata": nodata,
               "tiled": True, "blockxsize": 16, "blockysize": 16, "compress": "LZW"}
    with rasterio.open(path, "w", **profile) as out:
        out.write(array, 1)
    return path


def write_zip(zip_path: Path, stem: str, array: np.ndarray, nodata=None) -> Path:
    """A zip holding <stem>.tif (plus a dummy PDF, like the JRC packages)."""
    tif = write_tif(zip_path.parent / "_src" / f"{stem}.tif", array, nodata)
    zip_path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(zip_path, "w") as z:
        z.write(tif, f"{stem}.tif")
        z.writestr("GHSL_Data_Package_2023.pdf", b"%PDF-1.4")
    return zip_path


def read(path) -> tuple[np.ndarray, dict]:
    with rasterio.open(path) as s:
        return s.read(1), s.profile
