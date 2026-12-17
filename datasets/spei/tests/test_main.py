import os

import h5py
import numpy as np
import pytest
import rasterio
from rio_cogeo.cogeo import cog_validate

import main

LAT = np.arange(-89.75, 90, 0.5)
LON = np.arange(-179.75, 180, 0.5)


def make_nc(path, n_months=14):
    """A SPEIbase-shaped file: (time, lat, lon), lat ascending, 1e30 fill, mid-month days."""
    days = [(np.datetime64(f"{1901 + i // 12}-{i % 12 + 1:02d}-16") - np.datetime64("1900-01-01")).astype(int)
            for i in range(n_months)]
    data = np.zeros((n_months, 360, 720), "float32")
    ilat, ilon = int(np.argmin(abs(LAT - 10.25))), int(np.argmin(abs(LON - 20.25)))
    data[:, ilat, ilon] = -1.75
    data[:, 0, :] = 1e30  # southernmost row = fill
    with h5py.File(path, "w") as f:
        f["time"] = np.array(days, "float64")
        f["lat"] = LAT
        f["lon"] = LON
        f.create_dataset("spei", data=data)


def make_dataset(tmp_path, start_year=1902):
    cfg = main.SpeiConfiguration(
        raw_dir=str(tmp_path / "raw"), output_dir=str(tmp_path / "out"),
        ingest_start_year=start_year,
        run={"backend": "local", "task_runner": "sequential", "run_parallel": False,
             "log_dir": str(tmp_path / "logs")},
    )
    ds = main.Spei(cfg)
    ds.backend = "local"  # normally set by Dataset.run()
    return ds


def test_cog_path_routing(tmp_path):
    ds = make_dataset(tmp_path, start_year=1981)
    out = tmp_path / "out" / "v2_11"
    assert ds.cog_path(3, 1980, 12) == out / "spei03_1901_1980" / "spei03_198012.tif"
    assert ds.cog_path(12, 1981, 1) == out / "spei12" / "spei12_198101.tif"


def test_convert_year(tmp_path):
    ds = make_dataset(tmp_path, start_year=1902)
    ds.nc_path(3).parent.mkdir(parents=True)
    make_nc(ds.nc_path(3))
    assert ds.years_in_file(3) == [1901, 1902]
    ds.convert_year(3, 1901)
    paths = [ds.cog_path(3, 1901, m) for m in range(1, 13)]
    assert all(p.parent.name == "spei03_1901_1901" for p in paths)
    for p in paths:
        assert cog_validate(str(p))[0]
    with rasterio.open(paths[5]) as s:
        assert s.overviews(1) == []
        assert next(s.sample([(20.25, 10.25)]))[0] == pytest.approx(-1.75)
        assert np.isnan(next(s.sample([(0.25, -89.75)]))[0])
    mtimes = [os.path.getmtime(p) for p in paths]
    ds.convert_year(3, 1901)
    assert [os.path.getmtime(p) for p in paths] == mtimes


def test_convert_year_partial_routes_to_ingest_folder(tmp_path):
    ds = make_dataset(tmp_path, start_year=1902)
    ds.nc_path(3).parent.mkdir(parents=True)
    make_nc(ds.nc_path(3))
    ds.convert_year(3, 1902)  # file has only Jan-Feb 1902
    written = sorted(p.name for p in (tmp_path / "out" / "v2_11" / "spei03").glob("*.tif"))
    assert written == ["spei03_190201.tif", "spei03_190202.tif"]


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
        ds.download(3)
    assert not ds.nc_path(3).exists()
    assert list(ds.nc_path(3).parent.glob("*")) == []


def test_main_converts_good_timescale_when_other_download_fails(tmp_path, monkeypatch):
    ds = make_dataset(tmp_path, start_year=1902)
    ds.backend = "serial"
    ds.retries, ds.retry_delay, ds.bypass_error_wrapper = 0, 0, False  # normally set by Dataset.run()
    ds.log_dir = tmp_path / "logs"
    ds.log_dir.mkdir()
    real_run_tasks = ds.run_tasks
    monkeypatch.setattr(ds, "run_tasks",
                        lambda *a, **k: real_run_tasks(*a, **{**k, "retries": 0, "retry_delay": 0}))

    def fake_download(ts):
        if ts == 12:
            raise IOError("boom")
        ds.nc_path(ts).parent.mkdir(parents=True, exist_ok=True)
        make_nc(ds.nc_path(ts))

    monkeypatch.setattr(ds, "download", fake_download)
    with pytest.raises(RuntimeError, match="12"):
        ds.main()
    assert len(list((tmp_path / "out" / "v2_11" / "spei03_1901_1901").glob("*.tif"))) == 12
    assert len(list((tmp_path / "out" / "v2_11" / "spei03").glob("*.tif"))) == 2
    assert not (tmp_path / "out" / "v2_11" / "spei12").exists()
