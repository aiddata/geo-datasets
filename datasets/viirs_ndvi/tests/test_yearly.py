import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin

import yearly


def write(path, arr, transform=from_origin(0, 4, 1, 1)):
    with rasterio.open(path, "w", driver="GTiff", width=arr.shape[1], height=arr.shape[0], count=1,
                       dtype="float32", crs="EPSG:4326", transform=transform, nodata=np.nan) as d:
        d.write(arr.astype("float32"), 1)


def test_mean_ignores_nan(tmp_path):
    vals = [0.2, 0.4, np.nan]
    paths = []
    for i, v in enumerate(vals):
        a = np.full((4, 4), v, "float32")
        a[3, 3] = np.nan
        p = tmp_path / f"m{i}.tif"
        write(p, a)
        paths.append(p)
    out = tmp_path / "y.tif"
    yearly.yearly_mean(paths, out, strip_rows=2)
    with rasterio.open(out) as src:
        d = src.read(1)
        assert src.dtypes[0] == "float32" and np.isnan(src.nodata)
        assert src.transform.almost_equals(from_origin(0, 4, 1, 1))
    assert d[0, 0] == pytest.approx(0.3)
    assert np.isnan(d[3, 3])


def test_mismatched_grids(tmp_path):
    a, b = tmp_path / "a.tif", tmp_path / "b.tif"
    write(a, np.zeros((4, 4)))
    write(b, np.zeros((4, 4)), transform=from_origin(1, 4, 1, 1))
    with pytest.raises(ValueError):
        yearly.yearly_mean([a, b], tmp_path / "y.tif")
    c = tmp_path / "c.tif"
    write(c, np.zeros((4, 5)))
    with pytest.raises(ValueError):
        yearly.yearly_mean([a, c], tmp_path / "y.tif")
