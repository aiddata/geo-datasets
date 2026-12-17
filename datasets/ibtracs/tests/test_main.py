import sqlite3

import geopandas as gpd
import pytest
import shapely

import main
from conftest import make_nc, storm


def make_dataset(tmp_path, **over):
    kwargs = {"min_segments": 1, "max_segments": 100, **over}
    cfg = main.IbtracsConfiguration(
        raw_dir=str(tmp_path / "raw"), output_dir=str(tmp_path / "out"),
        run={"backend": "local", "task_runner": "sequential", "run_parallel": False,
             "log_dir": str(tmp_path / "logs")},
        **kwargs,
    )
    ds = main.Ibtracs(cfg)
    ds.backend = "local"  # normally set by Dataset.run()
    return ds


def write_source(ds):
    ds.nc_path.parent.mkdir(parents=True, exist_ok=True)
    make_nc(ds.nc_path, [storm(sid="A", n=4), storm(sid="B", n=3, lon0=179.0),
                         storm(sid="OLD", season=1970, n=3)])


def test_build_writes_gpkg(tmp_path):
    ds = make_dataset(tmp_path)
    write_source(ds)
    assert ds.build() == 3 + 2
    gdf = gpd.read_file(ds.output_path, layer=main.TABLE_NAME)
    assert len(gdf) == 5 and set(gdf["sid"]) == {"A", "B"}
    assert {"sid", "year", "month", "basin", "nature", "wind_kt", "category", "hours",
            "max_category_storm", "name", "season"} <= set(gdf.columns)
    main.check_rtree(ds.output_path)
    assert list(ds.output_path.parent.glob("*.tmp.gpkg")) == []


def test_build_sanity_range_keeps_old_file(tmp_path):
    ds = make_dataset(tmp_path, min_segments=50)
    write_source(ds)
    ds.output_path.parent.mkdir(parents=True)
    ds.output_path.write_bytes(b"previous good file")
    with pytest.raises(ValueError, match="outside"):
        ds.build()
    assert ds.output_path.read_bytes() == b"previous good file"
    assert list(ds.output_path.parent.glob("*.tmp.gpkg")) == []


def test_check_rtree_missing(tmp_path):
    path = tmp_path / "noidx.gpkg"
    gpd.GeoDataFrame({"a": [1]}, geometry=[shapely.LineString([(0, 0), (1, 1)])], crs=4326).to_file(
        path, layer=main.TABLE_NAME, driver="GPKG", SPATIAL_INDEX="NO")
    with sqlite3.connect(path) as c:
        assert not c.execute("SELECT name FROM sqlite_master WHERE name LIKE 'rtree%'").fetchall()
    with pytest.raises(RuntimeError):
        main.check_rtree(path)


class Resp:
    def __init__(self, body, length):
        self.body, self.headers = body, {"Content-Length": str(length)}
    def __enter__(self): return self
    def __exit__(self, *a): return False
    def raise_for_status(self): pass
    def iter_content(self, chunk_size): yield self.body


def test_download_always_refreshes(tmp_path, monkeypatch):
    ds = make_dataset(tmp_path)
    ds.nc_path.parent.mkdir(parents=True)
    ds.nc_path.write_bytes(b"old")
    monkeypatch.setattr(main.requests, "get", lambda *a, **k: Resp(b"new data", 8))
    ds.download()
    assert ds.nc_path.read_bytes() == b"new data"


def test_download_short_response_keeps_old(tmp_path, monkeypatch):
    ds = make_dataset(tmp_path)
    ds.nc_path.parent.mkdir(parents=True)
    ds.nc_path.write_bytes(b"old")
    monkeypatch.setattr(main.requests, "get", lambda *a, **k: Resp(b"x", 100))
    with pytest.raises(IOError):
        ds.download()
    assert ds.nc_path.read_bytes() == b"old"
    assert [p.name for p in ds.nc_path.parent.iterdir()] == [ds.nc_path.name]
