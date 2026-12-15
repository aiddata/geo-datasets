"""
The fixed sinusoidal grid of NASA's MODIS and VIIRS land tiles.

The world is 36 x 18 tiles; each 1 km tile is 1200 x 1200 pixels. Tile h/v
counts from the top-left (h east, v south).
"""

import math
import re

from rasterio.crs import CRS
from rasterio.transform import Affine

SIN_CRS = CRS.from_proj4("+proj=sinu +lon_0=0 +x_0=0 +y_0=0 +R=6371007.181 +units=m +no_defs")

EARTH_RADIUS = 6371007.181
GRID_X0 = -math.pi * EARTH_RADIUS            # -20015109.354
GRID_Y0 = math.pi * EARTH_RADIUS / 2         # 10007554.677
TILES_H, TILES_V = 36, 18
TILE_SIZE = 2 * math.pi * EARTH_RADIUS / TILES_H  # 1111950.5197 m
TILE_PIXELS = 1200
PIXEL_SIZE = TILE_SIZE / TILE_PIXELS         # 926.6254 m

_HV = re.compile(r"\.h(\d{2})v(\d{2})\.")


def parse_tile_hv(name: str) -> tuple[int, int]:
    """(h, v) from a granule name such as 'VJ113A3.A2023152.h17v07.002.<ts>.h5'."""
    m = _HV.search(name)
    if not m:
        raise ValueError(f"No .hNNvNN. tile id in {name!r}")
    return int(m.group(1)), int(m.group(2))


def tile_transform(h: int, v: int) -> Affine:
    """The affine transform of tile h/v's top-left pixel corner."""
    return Affine(
        PIXEL_SIZE, 0.0, GRID_X0 + h * TILE_SIZE,
        0.0, -PIXEL_SIZE, GRID_Y0 - v * TILE_SIZE,
    )
