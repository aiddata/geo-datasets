import h5py
import numpy as np
import pytest
import rasterio

import grid
import tiles

# mirrors the real VJ113A3 layout (array-valued attributes, two fill values)
GROUP = "HDFEOS/GRIDS/VIIRS_Grid_monthly_VI_1km/Data Fields"


def make_tile(path, ndvi, rel, scale=0.0001, fills=(-15000, -13000), valid=(-10000, 10000)):
    with h5py.File(path, "w") as f:
        g = f.create_group(GROUP)
        d = g.create_dataset("1 km monthly NDVI", data=ndvi.astype("int16"))
        d.attrs["_FillValue"] = np.array(fills, dtype="int16")
        d.attrs["valid_range"] = np.array(valid, dtype="int16")
        d.attrs["scale_factor"] = np.array([scale], dtype="float64")
        d.attrs["add_offset"] = np.array([0.0])
        r = g.create_dataset("1 km monthly pixel reliability", data=rel.astype("int8"))
        r.attrs["_FillValue"] = np.array([-4, -1], dtype="int8")
        r.attrs["valid_range"] = np.array([0, 11], dtype="int8")


def test_mask_ndvi_rules():
    raw = np.array([[5000, -15000, -13000, 12000, 3000, 3000, 3000, 2000, 2000, 2000, 2000, 2000]], dtype="int16")
    rel = np.array([[0, 0, 0, 0, 7, 8, 9, 6, 10, 11, -1, -4]], dtype="int8")
    out = tiles.mask_ndvi(raw, rel, fills=(-15000, -13000), valid_range=(-10000, 10000), scale=0.0001)
    assert out.dtype == np.float32
    assert out[0, 0] == pytest.approx(0.5)
    assert np.isnan(out[0, 1])   # first fill value
    assert np.isnan(out[0, 2])   # second fill value
    assert np.isnan(out[0, 3])   # outside valid range
    assert np.isnan(out[0, 4:7]).all()   # cloud shadow, snow/ice, cloud
    assert out[0, 7] == pytest.approx(0.2)   # poor: kept
    assert out[0, 8] == pytest.approx(0.2)   # estimated: kept
    assert out[0, 9] == pytest.approx(0.2)   # LTAVG: kept
    assert np.isnan(out[0, 10:12]).all()  # no data, water


def test_mask_ndvi_divide_convention():
    raw = np.array([[5000]], dtype="int16")
    rel = np.array([[0]], dtype="int8")
    out = tiles.mask_ndvi(raw, rel, fills=(-15000,), valid_range=(-10000, 10000), scale=10000.0)
    assert out[0, 0] == pytest.approx(0.5)


def test_read_tile(tmp_path):
    ndvi = np.full((1200, 1200), 4000, dtype="int16")
    ndvi[1, 1] = -13000
    rel = np.zeros((1200, 1200), dtype="int8")
    rel[0, 0] = 9
    p = tmp_path / "VJ113A3.A2023152.h17v07.002.2023193093004.h5"
    make_tile(p, ndvi, rel)
    out = tiles.read_tile(p)
    assert out.shape == (1200, 1200)
    assert np.isnan(out[0, 0])
    assert np.isnan(out[1, 1])
    assert out[5, 5] == pytest.approx(0.4)


def test_write_tile_tif(tmp_path):
    arr = np.full((1200, 1200), 0.3, dtype="float32")
    dst = tmp_path / "t.tif"
    tiles.write_tile_tif(arr, 17, 7, dst)
    with rasterio.open(dst) as src:
        assert src.shape == (1200, 1200)
        assert src.dtypes[0] == "float32"
        assert np.isnan(src.nodata)
        assert src.crs == grid.SIN_CRS
        assert src.transform.almost_equals(grid.tile_transform(17, 7))
