import ghsl_raster as gr
import numpy as np
import pytest
from helpers import read, write_tif
from rasterio.transform import from_origin
from rio_cogeo.cogeo import cog_validate


def test_strips_cover_all_rows(monkeypatch):
    monkeypatch.setattr(gr, "STRIP_ROWS", 4)
    assert list(gr.strips(10)) == [(0, 4), (4, 4), (8, 2)]
    assert list(gr.strips(3, rows=5)) == [(0, 3)]


def test_copy_strips_applies_fn_and_sums_valid_cells(tmp_path, monkeypatch):
    monkeypatch.setattr(gr, "STRIP_ROWS", 3)  # several strips, last one short
    a = np.arange(70, dtype="float64").reshape(7, 10)
    a[0, 0] = -200
    src = write_tif(tmp_path / "src.tif", a, nodata=-200)
    total = gr.copy_strips(str(src), tmp_path / "out.tif", "float32", -200,
                           lambda b: np.where(b == -200, b, b * 2))
    out, prof = read(tmp_path / "out.tif")
    assert prof["dtype"] == "float32" and prof["nodata"] == -200
    assert out[0, 0] == -200 and out[6, 9] == 138
    assert total == pytest.approx(2 * (a.sum() + 200))


def test_copy_strips_without_nodata_sums_everything(tmp_path):
    a = np.full((5, 5), 3, dtype="uint32")
    src = write_tif(tmp_path / "src.tif", a)
    assert gr.copy_strips(str(src), tmp_path / "out.tif", "uint32", None) == 75


def test_check_grid(tmp_path):
    ok = write_tif(tmp_path / "ok.tif", np.zeros((4, 6), "int16"))
    gr.check_grid(ok, 6, 4)
    with pytest.raises(ValueError, match="size 6x4"):
        gr.check_grid(ok, 7, 4)
    coarse = write_tif(tmp_path / "coarse.tif", np.zeros((4, 6), "int16"),
                       transform=from_origin(-180, 90, 0.5, 0.5))
    with pytest.raises(ValueError, match="cell size"):
        gr.check_grid(coarse, 6, 4)
    other_crs = write_tif(tmp_path / "crs.tif", np.zeros((4, 6), "int16"), crs="EPSG:3857")
    with pytest.raises(ValueError, match="CRS"):
        gr.check_grid(other_crs, 6, 4)


def test_check_total():
    gr.check_total("pop", 2020, 7_840_952_947, gr.POP_TOTALS, 0.001)
    gr.check_total("pop", 2020, 7_840_952_947 * 1.0009, gr.POP_TOTALS, 0.001)
    with pytest.raises(ValueError, match="differs from published"):
        gr.check_total("pop", 2020, 7_840_952_947 * 1.002, gr.POP_TOTALS, 0.001)
    with pytest.raises(ValueError, match="No published"):
        gr.check_total("pop", 2021, 1, gr.POP_TOTALS, 0.001)


def test_published_totals_cover_every_epoch():
    epochs = list(range(1975, 2031, 5))
    assert sorted(gr.POP_TOTALS) == epochs
    assert sorted(gr.BUILT_S_TOTALS) == epochs


def test_write_cog(tmp_path):
    src = write_tif(tmp_path / "src.tif", np.ones((40, 50), "float32"))
    gr.write_cog(src, tmp_path / "cog.tif", 3)
    assert cog_validate(str(tmp_path / "cog.tif"))[0]
