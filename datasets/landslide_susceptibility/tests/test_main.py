import os

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin
from rio_cogeo.cogeo import cog_validate

import main

# a small stand-in for the real 43200 x 15841 grid
SMALL = {"dtype": "int8", "nodata": 127, "width": 40, "height": 20,
         "res": 1 / 120, "left": -180.0, "top": 72.00006000333326}


def write_src(path, data=None, dtype="int8", nodata=127, crs="EPSG:4326", left=-180.0):
    if data is None:
        data = np.tile(np.arange(6, dtype=dtype), (20, 7))[:, :40]
        data[0, 0] = 127
    with rasterio.open(path, "w", driver="GTiff", width=data.shape[1], height=data.shape[0],
                       count=1, dtype=dtype, crs=crs, nodata=nodata,
                       transform=from_origin(left, SMALL["top"], SMALL["res"], SMALL["res"])) as d:
        d.write(data, 1)
    return data


def test_validate_ok(tmp_path):
    p = tmp_path / "s.tif"
    write_src(p)
    assert main.validate_source(p, SMALL) is None


@pytest.mark.parametrize("kwargs,needle", [
    ({"dtype": "int16"}, "dtype"),
    ({"nodata": -1}, "nodata"),
    ({"crs": "EPSG:3857"}, "CRS"),
    ({"left": -179.0}, "grid"),
    ({"data": np.full((20, 40), 9, "int8")}, "values"),
    ({"data": np.zeros((21, 40), "int8")}, "size"),
])
def test_validate_rejects(tmp_path, kwargs, needle):
    p = tmp_path / "s.tif"
    write_src(p, **kwargs)
    with pytest.raises(ValueError, match=needle):
        main.validate_source(p, SMALL)


def make_dataset(tmp_path):
    cfg = main.LandslideSusceptibilityConfiguration(
        source_url="https://example.invalid/x.tif",
        raw_dir=str(tmp_path / "raw"), output_dir=str(tmp_path / "out"),
        run={"backend": "local", "task_runner": "sequential", "run_parallel": False,
             "log_dir": str(tmp_path / "logs")},
    )
    ds = main.LandslideSusceptibility(cfg)
    ds.backend = "local"  # normally set by Dataset.run()
    ds.expected = SMALL
    return ds


def test_process_writes_identical_cog(tmp_path):
    ds = make_dataset(tmp_path)
    ds.raw_path.parent.mkdir(parents=True)
    data = write_src(ds.raw_path)
    ds.process()
    assert cog_validate(str(ds.output_path))[0]
    with rasterio.open(ds.output_path) as s:
        assert s.overviews(1) == [] and s.dtypes[0] == "int8" and s.nodata == 127
        assert np.array_equal(s.read(1), data)
    mtime = os.path.getmtime(ds.output_path)
    ds.process()
    assert os.path.getmtime(ds.output_path) == mtime


def test_download_atomic_on_short_response(tmp_path, monkeypatch):
    ds = make_dataset(tmp_path)

    class Resp:
        headers = {"Content-Length": "100"}
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def raise_for_status(self): pass
        def iter_content(self, chunk_size): yield b"x" * 10

    monkeypatch.setattr(main.requests, "get", lambda *a, **k: Resp())
    with pytest.raises(IOError):
        ds.download()
    assert not ds.raw_path.exists()
    assert list(ds.raw_path.parent.glob("*")) == []
