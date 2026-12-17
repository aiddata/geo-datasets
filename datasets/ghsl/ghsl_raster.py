"""Raster helpers for the GHSL flow: strip-wise copying, grid and total checks, COG writing.

A global 30 arc-second GHS-POP array is 7.4 GB as float64, so everything here works in strips of
rows rather than reading whole rasters.
"""

from collections.abc import Callable
from pathlib import Path

import numpy as np
import rasterio
from rasterio.windows import Window

STRIP_ROWS = 1024
CELL_DEG = 1 / 120  # 30 arc-seconds

# JRC published global totals, GHSL Data Package 2023: table 20 (GHS-POP, people) and
# table 13 (GHS-BUILT-S total, m2).
POP_TOTALS = {
    1975: 4_069_437_259, 1980: 4_444_007_748, 1985: 4_861_730_652, 1990: 5_316_175_909,
    1995: 5_743_219_510, 2000: 6_148_899_024, 2005: 6_558_176_175, 2010: 6_985_603_172,
    2015: 7_426_597_609, 2020: 7_840_952_947, 2025: 8_191_988_536, 2030: 8_546_141_407,
}
BUILT_S_TOTALS = {
    1975: 173_579_688_013, 1980: 194_287_591_836, 1985: 220_083_865_086, 1990: 249_833_100_538,
    1995: 280_112_957_342, 2000: 315_676_641_605, 2005: 345_785_691_160, 2010: 382_248_138_896,
    2015: 422_815_687_372, 2020: 464_586_276_041, 2025: 491_637_335_418, 2030: 509_277_184_552,
}


def staged_profile(src_profile: dict, dtype: str, nodata) -> dict:
    """A tiled LZW GeoTIFF profile on the source grid."""
    return {
        "driver": "GTiff", "width": src_profile["width"], "height": src_profile["height"],
        "count": 1, "dtype": dtype, "crs": src_profile["crs"], "transform": src_profile["transform"],
        "nodata": nodata, "tiled": True, "blockxsize": 512, "blockysize": 512,
        "compress": "LZW", "BIGTIFF": "IF_SAFER",
    }


def strips(height: int, rows: int | None = None):
    rows = rows or STRIP_ROWS
    for r0 in range(0, height, rows):
        yield r0, min(rows, height - r0)


def valid_sum(block: np.ndarray, nodata) -> float:
    """Sum of the cells that are not nodata, as float64."""
    if nodata is None:
        return float(block.sum(dtype="float64"))
    return float(block[block != nodata].sum(dtype="float64"))


def copy_strips(src: str, dst: Path, dtype: str, nodata,
                fn: Callable[[np.ndarray], np.ndarray] | None = None) -> float:
    """Copy band 1 of src to a staged GeoTIFF strip by strip, applying fn to each strip.

    Returns the float64 sum of the written cells that are not nodata.
    """
    total = 0.0
    with rasterio.open(src) as s:
        profile = staged_profile(s.profile, dtype, nodata)
        with rasterio.open(dst, "w", **profile) as out:
            for r0, n in strips(s.height):
                w = Window(0, r0, s.width, n)
                block = s.read(1, window=w)
                if fn is not None:
                    block = fn(block)
                block = block.astype(dtype, copy=False)
                total += valid_sum(block, nodata)
                out.write(block, 1, window=w)
    return total


def check_grid(path, width: int, height: int) -> None:
    """Raise unless path is EPSG:4326 at 30 arc-seconds with the expected size."""
    with rasterio.open(path) as s:
        problems = []
        if s.crs is None or s.crs.to_epsg() != 4326:
            problems.append(f"CRS {s.crs}")
        if (s.width, s.height) != (width, height):
            problems.append(f"size {s.width}x{s.height}, expected {width}x{height}")
        if abs(s.res[0] - CELL_DEG) > 1e-9 or abs(s.res[1] - CELL_DEG) > 1e-9:
            problems.append(f"cell size {s.res}")
    if problems:
        raise ValueError(f"Unexpected grid in {path}: " + "; ".join(problems))


def check_total(name: str, year: int, total: float, published: dict, rel_tol: float) -> None:
    """Raise if total differs from the published value for year by more than rel_tol."""
    expected = published.get(year)
    if expected is None:
        raise ValueError(f"No published {name} total for {year}")
    diff = abs(total - expected) / expected
    if diff > rel_tol:
        raise ValueError(
            f"{name} {year} total {total:,.0f} differs from published {expected:,.0f} "
            f"by {diff:.4%} (tolerance {rel_tol:.4%})"
        )


def same_grid(a, b) -> bool:
    """True if two open rasters share size and (to float precision) transform."""
    if (a.width, a.height) != (b.width, b.height):
        return False
    return all(abs(x - y) < 1e-9 for x, y in zip(a.transform, b.transform))


def write_cog(src: Path, dst: Path, predictor: int) -> None:
    """Copy src to a COG without overviews and validate it; raise if invalid."""
    from rasterio.shutil import copy as rio_copy
    from rio_cogeo.cogeo import cog_validate

    rio_copy(src, dst, driver="COG", compress="LZW", predictor=predictor,
             OVERVIEWS="NONE", BIGTIFF="IF_SAFER")
    result = cog_validate(str(dst))  # "recommend internal overviews" is expected
    if not result[0]:
        raise RuntimeError(f"Invalid COG {dst}: {result[1]}")
