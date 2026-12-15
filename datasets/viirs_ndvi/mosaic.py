"""Mosaic sinusoidal tile GeoTIFFs in a VRT and warp them to EPSG:4326."""

from pathlib import Path
from xml.sax.saxutils import escape

import numpy as np
import rasterio
from rasterio.enums import Resampling
from rasterio.transform import from_origin
from rasterio.vrt import WarpedVRT
from rasterio.windows import Window

from grid import GRID_X0, GRID_Y0, PIXEL_SIZE, SIN_CRS, TILE_PIXELS, TILES_H, TILES_V, parse_tile_hv

# 30 arc-seconds, global
OUT_RES = 1 / 120
OUT_WIDTH, OUT_HEIGHT = 43200, 21600
OUT_TRANSFORM = from_origin(-180, 90, OUT_RES, OUT_RES)
STRIP_ROWS = 512


def build_vrt(tile_tifs, dst_vrt) -> None:
    """A global sinusoidal VRT with each tile at its h/v slot.

    Each tile's h/v comes from its file name (anything containing hNNvNN).
    """
    sources = []
    for path in tile_tifs:
        name = Path(path).name
        h, v = parse_tile_hv("." + name.replace(".tif", ".").replace("_", "."))
        sources.append(
            f"""    <ComplexSource>
      <SourceFilename relativeToVRT="0">{escape(str(Path(path).resolve()))}</SourceFilename>
      <SourceBand>1</SourceBand>
      <SrcRect xOff="0" yOff="0" xSize="{TILE_PIXELS}" ySize="{TILE_PIXELS}"/>
      <DstRect xOff="{h * TILE_PIXELS}" yOff="{v * TILE_PIXELS}" xSize="{TILE_PIXELS}" ySize="{TILE_PIXELS}"/>
      <NODATA>nan</NODATA>
    </ComplexSource>"""
        )
    xml = f"""<VRTDataset rasterXSize="{TILES_H * TILE_PIXELS}" rasterYSize="{TILES_V * TILE_PIXELS}">
  <SRS>{escape(SIN_CRS.to_wkt())}</SRS>
  <GeoTransform>{GRID_X0!r}, {PIXEL_SIZE!r}, 0.0, {GRID_Y0!r}, 0.0, {-PIXEL_SIZE!r}</GeoTransform>
  <VRTRasterBand dataType="Float32" band="1">
    <NoDataValue>nan</NoDataValue>
{chr(10).join(sources)}
  </VRTRasterBand>
</VRTDataset>
"""
    Path(dst_vrt).write_text(xml)


def warp_to_gtiff(vrt, dst, transform=OUT_TRANSFORM, width=OUT_WIDTH, height=OUT_HEIGHT,
                  strip_rows=STRIP_ROWS) -> None:
    """Warp the VRT to EPSG:4326 (average resampling, NaN nodata), strip by strip."""
    profile = {
        "driver": "GTiff", "width": width, "height": height, "count": 1, "dtype": "float32",
        "crs": "EPSG:4326", "transform": transform, "nodata": np.nan,
        "tiled": True, "blockxsize": 512, "blockysize": 512, "compress": "LZW", "predictor": 3,
        "BIGTIFF": "IF_SAFER",
    }
    with rasterio.open(vrt) as src, WarpedVRT(
        src, crs="EPSG:4326", transform=transform, width=width, height=height,
        resampling=Resampling.average, src_nodata=np.nan, nodata=np.nan, dtype="float32",
    ) as warped, rasterio.open(dst, "w", **profile) as out:
        for row in range(0, height, strip_rows):
            window = Window(0, row, width, min(strip_rows, height - row))
            out.write(warped.read(1, window=window), 1, window=window)
