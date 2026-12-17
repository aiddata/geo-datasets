import dataclasses

import ghsl_raster
import main
import numpy as np
import pytest
from helpers import read, write_tif, write_zip
from rio_cogeo.cogeo import cog_validate

W, H = 12, 7


@pytest.fixture
def small_grid(monkeypatch):
    """Shrink the expected grid to W x H and give pop/built_s totals for 2020 only."""
    monkeypatch.setattr(main, "HEIGHT", H)
    monkeypatch.setattr(ghsl_raster, "STRIP_ROWS", 3)
    products = {k: dataclasses.replace(p, width=W) for k, p in main.PRODUCTS.items()}
    products["pop"] = dataclasses.replace(products["pop"], totals={2020: 84.0})
    products["built_s"] = dataclasses.replace(products["built_s"], totals={2020: 168.0})
    monkeypatch.setattr(main, "PRODUCTS", products)


def make_dataset(tmp_path, product="smod", years="2020", **kw):
    cfg = main.GhslConfiguration(
        product=product, years=years,
        raw_dir=str(tmp_path / "raw"), output_dir=str(tmp_path / "out"),
        run={"backend": "local", "task_runner": "sequential", "run_parallel": False,
             "log_dir": str(tmp_path / "logs")},
        **kw,
    )
    ds = main.Ghsl(cfg)
    ds.backend = "local"  # normally set by Dataset.run()
    return ds


def put_zip(ds, product, year, array, nodata=None):
    return write_zip(ds.raw_zip(product, year), ds.stem(product, year), array, nodata)


def ready_for_main(ds, tmp_path, monkeypatch):
    """Settings Dataset.run() normally provides; no retries so failures surface at once."""
    ds.backend = "serial"
    ds.retries, ds.retry_delay, ds.bypass_error_wrapper = 0, 0, False
    ds.log_dir = tmp_path / "logs"
    ds.log_dir.mkdir(exist_ok=True)
    real_run_tasks = ds.run_tasks
    monkeypatch.setattr(ds, "run_tasks",
                        lambda *a, **k: real_run_tasks(*a, **{**k, "retries": 0, "retry_delay": 0}))
    return ds


# configuration

def test_years_default_to_all_epochs(tmp_path):
    assert make_dataset(tmp_path, years="").years == list(range(1975, 2031, 5))
    assert make_dataset(tmp_path, years=" 2020, 1975,2020 ").years == [1975, 2020]


def test_bad_year_or_product_fails_early(tmp_path):
    with pytest.raises(ValueError, match="Not GHSL epochs"):
        make_dataset(tmp_path, years="2021")
    with pytest.raises(ValueError, match="Unknown product"):
        make_dataset(tmp_path, product="built_v")


# names

def test_urls_match_jrc_layout(tmp_path):
    ds = make_dataset(tmp_path)
    base = "https://jeodpp.jrc.ec.europa.eu/ftp/jrc-opendata/GHSL"
    assert ds.zip_url("smod", 2020) == (
        f"{base}/GHS_SMOD_GLOBE_R2023A/GHS_SMOD_E2020_GLOBE_R2023A_4326_30ss/V2-0/"
        "GHS_SMOD_E2020_GLOBE_R2023A_4326_30ss_V2_0.zip")
    assert ds.zip_url("pop", 1975) == (
        f"{base}/GHS_POP_GLOBE_R2023A/GHS_POP_E1975_GLOBE_R2023A_4326_30ss/V1-0/"
        "GHS_POP_E1975_GLOBE_R2023A_4326_30ss_V1_0.zip")
    assert ds.zip_url("built_s", 2030) == (
        f"{base}/GHS_BUILT_S_GLOBE_R2023A/GHS_BUILT_S_E2030_GLOBE_R2023A_4326_30ss/V1-0/"
        "GHS_BUILT_S_E2030_GLOBE_R2023A_4326_30ss_V1_0.zip")


def test_output_paths(tmp_path):
    ds = make_dataset(tmp_path)
    out = tmp_path / "out" / "r2023a"
    assert ds.cog_path("smod", 1990) == out / "smod" / "ghsl_smod_r2023a_1990.tif"
    assert ds.cog_path("built_s", 2030) == out / "built_s" / "ghsl_built_s_r2023a_2030.tif"
    assert ds.group_path("urban_centre", 2020) == (
        out / "pop_by_smod" / "urban_centre" / "ghsl_pop_urban_centre_r2023a_2020.tif")
    assert ds.raw_zip("pop", 2020) == (
        tmp_path / "raw" / "r2023a" / "pop" / "GHS_POP_E2020_GLOBE_R2023A_4326_30ss_V1_0.zip")


# conversion

def test_convert_smod_turns_class_0_into_nodata(tmp_path, small_grid):
    ds = make_dataset(tmp_path, "smod")
    a = np.full((H, W), 11, "int16")
    a[0, :4] = [0, 30, -200, 10]
    put_zip(ds, "smod", 2020, a, nodata=-200)
    ds.convert(2020)
    out = ds.cog_path("smod", 2020)
    assert cog_validate(str(out))[0]
    arr, prof = read(out)
    assert prof["dtype"] == "int16" and prof["nodata"] == -200
    assert arr[0, :4].tolist() == [-200, 30, -200, 10]
    assert (arr[1:] == 11).all()
    assert not (tmp_path / "raw" / "r2023a" / "work").exists()


def test_convert_pop_writes_float32_and_checks_total(tmp_path, small_grid):
    ds = make_dataset(tmp_path, "pop")
    a = np.ones((H, W), "float64")  # 84 people in all
    put_zip(ds, "pop", 2020, a, nodata=-200)
    ds.convert(2020)
    arr, prof = read(ds.cog_path("pop", 2020))
    assert prof["dtype"] == "float32" and prof["nodata"] == -200
    assert arr.sum() == 84


def test_convert_pop_fails_on_wrong_total(tmp_path, small_grid):
    ds = make_dataset(tmp_path, "pop")
    put_zip(ds, "pop", 2020, np.full((H, W), 2.0), nodata=-200)  # 168, published 84
    with pytest.raises(ValueError, match="differs from published"):
        ds.convert(2020)
    assert not ds.cog_path("pop", 2020).exists()
    ds2 = make_dataset(tmp_path, "pop", check_totals=False)
    ds2.convert(2020)
    assert ds2.cog_path("pop", 2020).exists()


def test_convert_built_s_keeps_uint32(tmp_path, small_grid):
    ds = make_dataset(tmp_path, "built_s")
    put_zip(ds, "built_s", 2020, np.full((H, W), 2, "uint32"))
    ds.convert(2020)
    arr, prof = read(ds.cog_path("built_s", 2020))
    assert prof["dtype"] == "uint32" and prof["nodata"] is None
    assert arr.sum() == 168


def test_convert_rejects_wrong_grid(tmp_path, small_grid):
    ds = make_dataset(tmp_path, "smod")
    put_zip(ds, "smod", 2020, np.full((H, W + 1), 11, "int16"), nodata=-200)
    with pytest.raises(ValueError, match="Unexpected grid"):
        ds.convert(2020)


def test_convert_skips_existing_output(tmp_path, small_grid):
    ds = make_dataset(tmp_path, "smod")
    out = ds.cog_path("smod", 2020)
    out.parent.mkdir(parents=True)
    out.write_bytes(b"existing")
    ds.convert(2020)  # no zip needed: nothing is read
    assert out.read_bytes() == b"existing"


# population by SMOD class

def write_inputs(ds, smod, pop, year=2020):
    write_tif(ds.cog_path("smod", year), smod, nodata=-200)
    write_tif(ds.cog_path("pop", year), pop, nodata=-200)


def test_split_population_by_smod_group(tmp_path, small_grid):
    ds = make_dataset(tmp_path, "pop_by_smod")
    smod = np.full((H, W), 11, "int16")
    smod[0, :6] = [30, 23, 22, 21, 13, 10]
    smod[1, 0] = -200
    pop = np.arange(H * W, dtype="float32").reshape(H, W)
    pop[1, 0] = 0  # nodata SMOD cells hold no people in the real data
    write_inputs(ds, smod, pop)
    ds.split_population(2020)
    parts = {g: read(ds.group_path(g, 2020))[0] for g in main.SMOD_GROUPS}
    for g in parts:
        assert cog_validate(str(ds.group_path(g, 2020)))[0]
    assert parts["urban_centre"][0, 0] == pop[0, 0]
    assert parts["urban_cluster"][0, 1:4].tolist() == pop[0, 1:4].tolist()
    assert parts["rural"][0, 4:6].tolist() == pop[0, 4:6].tolist()
    assert parts["urban_centre"][0, 1] == 0 and parts["rural"][0, 0] == 0
    assert sum(p.sum() for p in parts.values()) == pytest.approx(pop.sum())


def test_split_population_fails_when_groups_miss_people(tmp_path, small_grid):
    ds = make_dataset(tmp_path, "pop_by_smod")
    smod = np.full((H, W), -200, "int16")  # every cell nodata, yet people live there
    write_inputs(ds, smod, np.ones((H, W), "float32"))
    with pytest.raises(ValueError, match="groups add up"):
        ds.split_population(2020)


def test_split_population_needs_inputs(tmp_path, small_grid):
    ds = make_dataset(tmp_path, "pop_by_smod")
    with pytest.raises(FileNotFoundError, match="needs the smod and pop"):
        ds.split_population(2020)


def test_split_population_rejects_different_grids(tmp_path, small_grid):
    ds = make_dataset(tmp_path, "pop_by_smod")
    write_tif(ds.cog_path("smod", 2020), np.full((H, W), 11, "int16"), nodata=-200)
    write_tif(ds.cog_path("pop", 2020), np.ones((H, W + 1), "float32"), nodata=-200)
    with pytest.raises(ValueError, match="grids differ"):
        ds.split_population(2020)


# flow

def test_main_runs_downloaded_epochs_and_reports_failures(tmp_path, small_grid, monkeypatch):
    ds = ready_for_main(make_dataset(tmp_path, "smod", years="2015,2020"), tmp_path, monkeypatch)
    put_zip(ds, "smod", 2020, np.full((H, W), 11, "int16"), nodata=-200)

    def fake_download(year):
        if year == 2015:
            raise OSError("server said no")

    monkeypatch.setattr(ds, "download", fake_download)
    with pytest.raises(RuntimeError, match=r"failed downloads \[2015\]"):
        ds.main()
    assert ds.cog_path("smod", 2020).exists()
    assert not ds.cog_path("smod", 2015).exists()


def test_main_pop_by_smod_downloads_nothing(tmp_path, small_grid, monkeypatch):
    ds = ready_for_main(make_dataset(tmp_path, "pop_by_smod"), tmp_path, monkeypatch)
    write_inputs(ds, np.full((H, W), 30, "int16"), np.ones((H, W), "float32"))
    monkeypatch.setattr(ds, "download", lambda y: pytest.fail("pop_by_smod must not download"))
    ds.main()
    assert ds.group_path("urban_centre", 2020).exists()


def test_main_deletes_zips_only_when_asked(tmp_path, small_grid, monkeypatch):
    ds = ready_for_main(make_dataset(tmp_path, "smod", keep_raw=False), tmp_path, monkeypatch)
    z = put_zip(ds, "smod", 2020, np.full((H, W), 11, "int16"), nodata=-200)
    monkeypatch.setattr(ds, "download", lambda y: None)
    ds.main()
    assert not z.exists() and ds.cog_path("smod", 2020).exists()
