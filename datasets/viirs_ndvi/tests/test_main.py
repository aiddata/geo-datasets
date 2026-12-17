import numpy as np
import pytest
from rio_cogeo import cog_validate
import rasterio
from rasterio.transform import from_origin

import main
from test_tiles import make_tile


def test_granule_url():
    g = {"links": [
        {"rel": "http://esipfed.org/ns/fedsearch/1.1/metadata#", "href": "https://x/meta.xml"},
        {"rel": "http://esipfed.org/ns/fedsearch/1.1/data#", "href": "s3://bucket/a.h5"},
        {"rel": "http://esipfed.org/ns/fedsearch/1.1/data#", "href": "https://data/a.h5"},
    ]}
    assert main.granule_url(g) == "https://data/a.h5"
    assert main.granule_url({"links": []}) is None


def test_month_range():
    months = main.month_range(2018)
    assert len(months) == 12
    assert months[0] == (1, "2018-01-01T00:00:00Z", "2018-01-31T23:59:59Z")
    assert months[1][2] == "2018-02-28T23:59:59Z"


def make_dataset(tmp_path, keep_raw):
    cfg = main.ViirsNdviConfiguration(
        product="VJ113A3", version="002", years="2023",
        raw_dir=str(tmp_path / "raw"), process_dir=str(tmp_path / "work"),
        output_dir=str(tmp_path / "out"), earthdata_token="x", keep_raw=keep_raw,
        overwrite_download=False, overwrite_processing=False,
        run={"backend": "local", "task_runner": "sequential", "run_parallel": False,
             "log_dir": str(tmp_path / "logs")},
    )
    ds = main.ViirsNdvi(cfg)
    # backend is normally set by Dataset.run(); "local" makes get_logger return a stdlib logger
    ds.backend = "local"
    return ds


@pytest.mark.parametrize("keep_raw", [True, False])
def test_process_month(tmp_path, keep_raw):
    ds = make_dataset(tmp_path, keep_raw)
    raw = ds.raw_month_dir(2023, 6)
    raw.mkdir(parents=True)
    for hv, val in (("h17v07", 3000), ("h18v07", 6000)):
        make_tile(raw / f"VJ113A3.A2023152.{hv}.002.2023193093004.h5",
                  np.full((1200, 1200), val, "int16"), np.zeros((1200, 1200), "int8"))
    ds.process_month(2023, 6)
    out = ds.monthly_path(2023, 6)
    assert out.name == "viirs_ndvi_202306.tif"
    assert cog_validate(str(out))[0]
    with rasterio.open(out) as src:
        assert src.overviews(1) == []
        r, c = src.index(-5, 15)
        assert src.read(1, window=((r, r + 1), (c, c + 1)))[0, 0] == pytest.approx(0.3, abs=1e-6)
    assert raw.exists() == keep_raw
    assert not ds.work_month_dir(2023, 6).exists()
    # a second call is a no-op when the output exists
    mtime = out.stat().st_mtime_ns
    ds.process_month(2023, 6)
    assert out.stat().st_mtime_ns == mtime


def test_process_year_needs_12_months(tmp_path):
    ds = make_dataset(tmp_path, True)
    ds.process_year(2023)
    assert not ds.yearly_path(2023).exists()


def test_main_skips_month_with_failed_download(tmp_path, monkeypatch):
    monkeypatch.setattr(main, "EXPECTED_TILES", 2)
    ds = make_dataset(tmp_path, True)
    ds.years = [2023]
    ds.log_dir = tmp_path / "logs"
    ds.log_dir.mkdir()
    ds.retries, ds.retry_delay = 0, 0
    ds.bypass_error_wrapper = False
    ds.backend = "serial"

    def fake_search(year, month, start, end):
        if month in (5, 6):
            return [f"https://data/VJ113A3.A2023.h17v07.{month}.h5",
                    f"https://data/VJ113A3.A2023.h18v07.{month}.h5"]
        return []

    def fake_download(url, dst):
        if url.endswith("h18v07.5.h5"):
            raise IOError("boom")

    processed, years = [], []
    ds.search_month = fake_search
    ds.download = fake_download
    ds.process_month = lambda year, month: processed.append((year, month))
    ds.process_year = lambda year: years.append(year)
    ds.main()
    assert (2023, 6) in processed
    assert (2023, 5) not in processed
    assert years == [2023]


def run_main_with_stubs(tmp_path, search):
    ds = make_dataset(tmp_path, True)
    ds.years = [2023]
    ds.log_dir = tmp_path / "logs"
    ds.log_dir.mkdir()
    ds.retries, ds.retry_delay = 0, 0
    ds.bypass_error_wrapper = False
    ds.backend = "serial"
    processed, years = [], []
    ds.search_month = search
    ds.download = lambda url, dst: None
    ds.process_month = lambda year, month: processed.append((year, month))
    ds.process_year = lambda year: years.append(year)
    ds.main()
    return processed, years


def test_main_skips_month_with_too_few_tiles(tmp_path, monkeypatch):
    monkeypatch.setattr(main, "EXPECTED_TILES", 3)

    def search(year, month, start, end):
        n = {4: 2, 5: 3}.get(month, 0)  # April incomplete, May complete, others unpublished
        return [f"https://data/VJ113A3.A2023.h{i:02d}v07.{month}.h5" for i in range(n)]

    processed, years = run_main_with_stubs(tmp_path, search)
    assert (2023, 5) in processed
    assert (2023, 4) not in processed
    assert years == [2023]


def test_main_with_no_months_to_process(tmp_path, monkeypatch):
    monkeypatch.setattr(main, "EXPECTED_TILES", 3)
    # every month incomplete: run_tasks would raise on an empty list
    processed, years = run_main_with_stubs(
        tmp_path, lambda y, m, s, e: ["https://data/VJ113A3.A2023.h01v07.1.h5"])
    assert processed == []
    assert years == [2023]


def test_download_atomic_on_short_response(tmp_path, monkeypatch):
    ds = make_dataset(tmp_path, True)

    class Resp:
        headers = {"Content-Length": "100"}

        def raise_for_status(self):
            pass

        def iter_content(self, chunk_size):
            yield b"x" * 40

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    monkeypatch.setattr(main.requests, "get", lambda *a, **k: Resp())
    dst = tmp_path / "m" / "a.h5"
    with pytest.raises(IOError):
        ds.download("https://data/a.h5", dst)
    assert list(dst.parent.iterdir()) == []


def test_download_success_replaces_stale_part(tmp_path, monkeypatch):
    ds = make_dataset(tmp_path, True)

    class Resp:
        headers = {"Content-Length": "4"}

        def raise_for_status(self):
            pass

        def iter_content(self, chunk_size):
            yield b"abcd"

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    monkeypatch.setattr(main.requests, "get", lambda *a, **k: Resp())
    dst = tmp_path / "m" / "a.h5"
    dst.parent.mkdir()
    (dst.parent / "a.h5.part").write_bytes(b"old junk")
    ds.download("https://data/a.h5", dst)
    assert dst.read_bytes() == b"abcd"
    assert [p.name for p in dst.parent.iterdir()] == ["a.h5"]


def test_clean_stale(tmp_path):
    ds = make_dataset(tmp_path, True)
    raw = ds.raw_month_dir(2023, 6)
    raw.mkdir(parents=True)
    (raw / "a.h5.part").write_bytes(b"x")
    (raw / "b.h5").write_bytes(b"x")
    for name in ("202306", "2023_yearly", "other"):
        (ds.process_dir / name).mkdir(parents=True)
    ds.clean_stale()
    assert [p.name for p in raw.iterdir()] == ["b.h5"]
    assert [p.name for p in ds.process_dir.iterdir()] == ["other"]


def test_search_month_warnings_and_retries(tmp_path, monkeypatch, caplog):
    ds = make_dataset(tmp_path, True)
    good = {"links": [{"rel": "x/data#", "href": "https://d/a.h5"}]}

    class Resp:
        headers = {"CMR-Hits": "5"}

        def raise_for_status(self):
            pass

        def json(self):
            return {"feed": {"entry": [good, {"links": []}]}}

    class Session:
        def get(self, *a, **k):
            return Resp()

    monkeypatch.setattr(main, "cmr_session", lambda: Session())
    with caplog.at_level("WARNING"):
        urls = ds.search_month(2023, 6, "s", "e")
    assert urls == ["https://d/a.h5"]
    assert "pagination truncated" in caplog.text
    assert "no https .h5 URL" in caplog.text


def test_cmr_session_retry_config():
    adapter = main.cmr_session().get_adapter("https://cmr.earthdata.nasa.gov")
    assert adapter.max_retries.total == 5
    assert adapter.max_retries.backoff_factor == 2
    assert 503 in adapter.max_retries.status_forcelist


def test_latest_tiles_keeps_newest_production(tmp_path):
    names = [
        "VJ113A3.A2023152.h17v07.002.2023193093004.h5",
        "VJ113A3.A2023152.h17v07.002.2023250000000.h5",
        "VJ113A3.A2023152.h18v07.002.2023193093004.h5",
    ]
    kept, ignored = main.latest_tiles([tmp_path / n for n in names])
    assert [p.name for p in kept] == [names[1], names[2]]
    assert ignored == 1
    assert main.latest_tiles([]) == ([], 0)


def test_process_year(tmp_path):
    ds = make_dataset(tmp_path, True)
    transform = from_origin(0, 64, 1, 1)
    for m in range(1, 13):
        arr = np.full((64, 64), m / 20, "float32")
        arr[0, 0] = np.nan
        if m > 6:
            arr[1, 1] = np.nan
        path = ds.monthly_path(2023, m)
        path.parent.mkdir(parents=True, exist_ok=True)
        with rasterio.open(path, "w", driver="GTiff", width=64, height=64, count=1, dtype="float32",
                           crs="EPSG:4326", transform=transform, nodata=np.nan) as d:
            d.write(arr, 1)
    ds.process_year(2023)
    out = ds.yearly_path(2023)
    assert cog_validate(str(out))[0]
    with rasterio.open(out) as src:
        d = src.read(1)
    assert d[5, 5] == pytest.approx(np.mean([m / 20 for m in range(1, 13)]), abs=1e-6)
    assert d[1, 1] == pytest.approx(np.mean([m / 20 for m in range(1, 7)]), abs=1e-6)
    assert np.isnan(d[0, 0])
    assert not (ds.process_dir / "2023_yearly").exists()
    mtime = out.stat().st_mtime_ns
    ds.process_year(2023)
    assert out.stat().st_mtime_ns == mtime


def test_write_cog_fails_loudly(tmp_path, monkeypatch):
    ds = make_dataset(tmp_path, True)
    src = tmp_path / "s.tif"
    with rasterio.open(src, "w", driver="GTiff", width=8, height=8, count=1, dtype="float32") as d:
        d.write(np.zeros((8, 8), "float32"), 1)
    import rio_cogeo.cogeo as cogeo
    monkeypatch.setattr(cogeo, "cog_validate", lambda p: (False, ["bad"], []))
    with pytest.raises(RuntimeError, match="bad"):
        ds.write_cog(src, tmp_path / "o.tif")
