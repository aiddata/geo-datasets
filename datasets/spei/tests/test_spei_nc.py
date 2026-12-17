import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin

import spei_nc

LAT = np.arange(-89.75, 90, 0.5)
LON = np.arange(-179.75, 180, 0.5)


def test_decode_months_mid_month():
    assert spei_nc.decode_months([380.0, 410.0, 439.0]) == [(1901, 1), (1901, 2), (1901, 3)]


@pytest.mark.parametrize("days", [[380.0, 439.0], [380.0, 385.0], [410.0, 439.0]])
def test_decode_months_rejects(days):
    with pytest.raises(ValueError):
        spei_nc.decode_months(days)


def test_check_grid():
    spei_nc.check_grid(LAT, LON)
    for lat, lon in ((LAT[::-1], LON), (LAT[:-1], LON), (LAT + 0.25, LON)):
        with pytest.raises(ValueError):
            spei_nc.check_grid(lat, lon)


def test_north_up_flips_and_masks():
    a = np.zeros((360, 720), "float32")
    a[0, 0] = 1.5          # southernmost row in the file
    a[359, 0] = -2.0       # northernmost row
    a[10, 10] = 1e30
    a[11, 11] = np.nan
    out = spei_nc.north_up(a)
    assert out.dtype == np.float32
    assert out[0, 0] == -2.0 and out[359, 0] == 1.5
    assert np.isnan(out[349, 10]) and np.isnan(out[348, 11])
    assert np.count_nonzero(np.isnan(out)) == 2


def test_write_gtiff(tmp_path):
    arr = np.full((360, 720), 0.5, "float32")
    dst = tmp_path / "m.tif"
    spei_nc.write_gtiff(arr, dst)
    with rasterio.open(dst) as s:
        assert (s.width, s.height) == (720, 360) and s.dtypes[0] == "float32"
        assert s.crs.to_epsg() == 4326 and np.isnan(s.nodata)
        assert s.transform.almost_equals(from_origin(-180, 90, 0.5, 0.5))
