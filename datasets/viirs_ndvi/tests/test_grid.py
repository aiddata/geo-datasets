import pytest
from rasterio.warp import transform as warp_points

import grid


def test_parse_tile_hv():
    assert grid.parse_tile_hv("VJ113A3.A2023152.h17v07.002.2023193093004.h5") == (17, 7)
    with pytest.raises(ValueError):
        grid.parse_tile_hv("no_tile_here.h5")


def test_tile_transform_origin_and_pixel_size():
    t = grid.tile_transform(0, 0)
    assert t.c == pytest.approx(-20015109.354)
    assert t.f == pytest.approx(10007554.677)
    assert t.a == pytest.approx(926.6254330558, rel=1e-9)
    assert t.e == pytest.approx(-926.6254330558, rel=1e-9)


def test_tile_centre_lands_where_expected():
    # h18v04: x from 0 to one tile east of the central meridian, y from
    # 4 to 5 tiles below the top (latitudes 50 to 40 degrees)
    t = grid.tile_transform(18, 4)
    x, y = t * (0, grid.TILE_PIXELS / 2)  # left edge, half way down
    lon, lat = warp_points(grid.SIN_CRS, "EPSG:4326", [x], [y])
    assert lon[0] == pytest.approx(0.0, abs=0.01)
    assert lat[0] == pytest.approx(45.0, abs=0.01)
