import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin

import grid
import mosaic
import tiles


def two_tiles(tmp_path):
    a = tmp_path / "h17v07.tif"
    b = tmp_path / "h18v07.tif"
    tiles.write_tile_tif(np.full((1200, 1200), 0.3, "float32"), 17, 7, a)
    tiles.write_tile_tif(np.full((1200, 1200), 0.6, "float32"), 18, 7, b)
    return [a, b]


def test_build_vrt(tmp_path):
    vrt = tmp_path / "m.vrt"
    mosaic.build_vrt(two_tiles(tmp_path), vrt)
    with rasterio.open(vrt) as src:
        assert (src.width, src.height) == (43200, 21600)
        assert src.crs == grid.SIN_CRS
        assert src.transform.almost_equals(grid.tile_transform(0, 0))
        # read inside tile h18v07: top-left of that tile
        win = rasterio.windows.Window(18 * 1200, 7 * 1200, 2, 2)
        assert np.allclose(src.read(1, window=win), 0.6)


def test_warp_window(tmp_path):
    vrt = tmp_path / "m.vrt"
    mosaic.build_vrt(two_tiles(tmp_path), vrt)
    res = 1 / 120
    transform = from_origin(-12, 20, res, res)
    out = tmp_path / "w.tif"
    mosaic.warp_to_gtiff(vrt, out, transform=transform, width=2880, height=1440, strip_rows=256)
    with rasterio.open(out) as src:
        data = src.read(1)
        def at(lon, lat):
            r, c = src.index(lon, lat)
            return data[r, c]
        assert at(-5, 15) == pytest.approx(0.3, abs=1e-6)
        assert at(5, 15) == pytest.approx(0.6, abs=1e-6)
        # the window is wider/taller than the tiles: outside both tiles is NaN
        # (tile edge at lat 15 is about -10.4 lon; the tiles end at lat 10)
        assert np.isnan(at(-11, 15))
        assert np.isnan(at(-9.9, 9.5))
        # inside near the tile corner is data
        assert at(-9.9, 10.05) == pytest.approx(0.3, abs=1e-6)


def test_global_grid_defaults():
    assert mosaic.OUT_WIDTH == 43200 and mosaic.OUT_HEIGHT == 21600
    assert mosaic.OUT_TRANSFORM.almost_equals(from_origin(-180, 90, 1 / 120, 1 / 120))
