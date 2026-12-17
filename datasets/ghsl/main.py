"""
GHSL (GEO-238): JRC Global Human Settlement Layer R2023A at 30 arc-seconds, one COG per epoch.

One product per run, chosen with `product`:
  smod         GHS-SMOD degree of urbanisation classes (int16, nodata -200)
  pop          GHS-POP resident population (float32)
  built_s      GHS-BUILT-S built-up surface, m2 (uint32)
  pop_by_smod  population split into urban centre / urban cluster / rural rasters, derived from the
               smod and pop COGs this flow already wrote for the same epochs; ingested with pop
               as one dataset group (ghsl_pop_r2023a_group_ingest.json)

Epochs are 1975-2030 every 5 years; 2025 and 2030 are JRC projections.
"""

import os
import shutil
import sys
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import rasterio
import requests
from rasterio.windows import Window

from data_manager import BaseDatasetConfiguration, Dataset, get_config

sys.path.insert(0, str(Path(__file__).resolve().parent))
from ghsl_raster import (
    BUILT_S_TOTALS,
    POP_TOTALS,
    check_grid,
    check_total,
    copy_strips,
    same_grid,
    staged_profile,
    strips,
    valid_sum,
    write_cog,
)

RELEASE = "R2023A"
EPOCHS = list(range(1975, 2031, 5))
HEIGHT = 21384
SMOD_NODATA = -200
POP_NODATA = -200


@dataclass(frozen=True)
class Product:
    code: str              # as in the JRC file names
    folder: str            # release folder on the JRC server
    version: int           # file version (V<n>-0)
    dtype: str
    nodata: float | None
    predictor: int         # COG predictor: 1 none, 2 integer, 3 float
    width: int
    totals: dict | None = None


def smod_fix(block: np.ndarray) -> np.ndarray:
    """SMOD: the undocumented class 0 becomes nodata."""
    block = block.astype("int16", copy=True)
    block[block == 0] = SMOD_NODATA
    return block


PRODUCTS = {
    "smod": Product("SMOD", "GHS_SMOD_GLOBE_R2023A", 2, "int16", SMOD_NODATA, 1, 43202),
    "pop": Product("POP", "GHS_POP_GLOBE_R2023A", 1, "float32", POP_NODATA, 3, 43202, POP_TOTALS),
    "built_s": Product("BUILT_S", "GHS_BUILT_S_GLOBE_R2023A", 1, "uint32", None, 2, 43201,
                       BUILT_S_TOTALS),
}
FIXES = {"smod": smod_fix}

# pop_by_smod groups: output folder -> SMOD classes
SMOD_GROUPS = {
    "urban_centre": [30],
    "urban_cluster": [21, 22, 23],
    "rural": [10, 11, 12, 13],
}
DERIVED = "pop_by_smod"


class GhslConfiguration(BaseDatasetConfiguration):
    # smod | pop | built_s | pop_by_smod
    product: str = "smod"
    # Comma-separated epochs (string for the Prefect form); empty means all of 1975-2030
    years: str = ""
    base_url: str = "https://jeodpp.jrc.ec.europa.eu/ftp/jrc-opendata/GHSL"
    raw_dir: str
    output_dir: str
    # Compare global sums of pop and built_s with JRC's published totals
    check_totals: bool = True
    total_tolerance: float = 0.001
    keep_raw: bool = True
    overwrite_download: bool = False
    overwrite_processing: bool = False


def parse_years(text: str) -> list[int]:
    if not text.strip():
        return list(EPOCHS)
    years = sorted({int(y) for y in text.split(",") if y.strip()})
    bad = [y for y in years if y not in EPOCHS]
    if bad:
        raise ValueError(f"Not GHSL epochs: {bad}; epochs are 1975-2030 every 5 years")
    return years


class Ghsl(Dataset):
    name = "GHSL"

    def __init__(self, config: GhslConfiguration):
        if config.product not in PRODUCTS and config.product != DERIVED:
            raise ValueError(
                f"Unknown product {config.product!r}; use one of "
                f"{', '.join([*PRODUCTS, DERIVED])}"
            )
        self.product = config.product
        self.years = parse_years(config.years)
        self.base_url = config.base_url.rstrip("/")
        self.raw_root = Path(config.raw_dir) / RELEASE.lower()
        self.out_root = Path(config.output_dir) / RELEASE.lower()
        self.check_totals = config.check_totals
        self.total_tolerance = config.total_tolerance
        self.keep_raw = config.keep_raw
        self.overwrite_download = config.overwrite_download
        self.overwrite_processing = config.overwrite_processing

    # names and paths

    @staticmethod
    def stem(product: str, year: int) -> str:
        p = PRODUCTS[product]
        return f"GHS_{p.code}_E{year}_GLOBE_{RELEASE}_4326_30ss_V{p.version}_0"

    def zip_url(self, product: str, year: int) -> str:
        p = PRODUCTS[product]
        folder = f"GHS_{p.code}_E{year}_GLOBE_{RELEASE}_4326_30ss"
        return f"{self.base_url}/{p.folder}/{folder}/V{p.version}-0/{self.stem(product, year)}.zip"

    def raw_zip(self, product: str, year: int) -> Path:
        return self.raw_root / product / f"{self.stem(product, year)}.zip"

    def zip_tif(self, product: str, year: int) -> str:
        return f"/vsizip/{self.raw_zip(product, year)}/{self.stem(product, year)}.tif"

    def cog_path(self, product: str, year: int) -> Path:
        return self.out_root / product / f"ghsl_{product}_{RELEASE.lower()}_{year}.tif"

    def group_path(self, group: str, year: int) -> Path:
        return self.out_root / DERIVED / group / f"ghsl_pop_{group}_{RELEASE.lower()}_{year}.tif"

    def work_dir(self, year: int) -> Path:
        return self.raw_root / "work" / f"{self.product}_{year}"

    # download

    def download(self, year: int):
        logger = self.get_logger()
        dst = self.raw_zip(self.product, year)
        if dst.exists() and not self.overwrite_download:
            logger.info(f"Exists, skipping download: {dst.name}")
            return
        url = self.zip_url(self.product, year)
        dst.parent.mkdir(parents=True, exist_ok=True)
        part = dst.with_name(dst.name + ".part")
        part.unlink(missing_ok=True)
        try:
            with requests.get(url, stream=True, timeout=600) as r:
                r.raise_for_status()
                expected = int(r.headers.get("Content-Length", 0))
                written = 0
                with open(part, "wb") as f:
                    for chunk in r.iter_content(chunk_size=1024 * 1024 * 8):
                        f.write(chunk)
                        written += len(chunk)
            if expected and written != expected:
                raise OSError(f"Incomplete download of {url}: {written} of {expected} bytes")
            os.replace(part, dst)
        except BaseException:
            part.unlink(missing_ok=True)
            raise
        logger.info(f"Downloaded {dst.name} ({written / 1e6:.0f} MB)")

    # conversion of the source products

    def convert(self, year: int):
        logger = self.get_logger()
        product = self.product
        p = PRODUCTS[product]
        out = self.cog_path(product, year)
        if out.exists() and not self.overwrite_processing:
            logger.info(f"Exists, skipping: {out.name}")
            return
        src = self.zip_tif(product, year)
        check_grid(src, p.width, HEIGHT)
        work = self.work_dir(year)
        shutil.rmtree(work, ignore_errors=True)
        work.mkdir(parents=True)
        try:
            staged, tmp_cog = work / "staged.tif", work / "cog.tif"
            total = copy_strips(src, staged, p.dtype, p.nodata, FIXES.get(product))
            if p.totals is not None:
                if self.check_totals:
                    check_total(product, year, total, p.totals, self.total_tolerance)
                logger.info(f"{product} {year}: global total {total:,.0f} "
                            f"(published {p.totals.get(year, float('nan')):,.0f})")
            write_cog(staged, tmp_cog, p.predictor)
            out.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(tmp_cog, out)
        finally:
            shutil.rmtree(work, ignore_errors=True)
            try:
                work.parent.rmdir()  # only if empty; other tasks may still be using it
            except OSError:
                pass
        logger.info(f"Wrote {out}")

    # population by SMOD class

    def split_population(self, year: int):
        logger = self.get_logger()
        outs = {g: self.group_path(g, year) for g in SMOD_GROUPS}
        if all(o.exists() for o in outs.values()) and not self.overwrite_processing:
            logger.info(f"Exists, skipping: pop_by_smod {year}")
            return
        smod_path, pop_path = self.cog_path("smod", year), self.cog_path("pop", year)
        missing = [str(x) for x in (smod_path, pop_path) if not x.exists()]
        if missing:
            raise FileNotFoundError(f"pop_by_smod {year} needs the smod and pop COGs: {missing}")
        work = self.work_dir(year)
        shutil.rmtree(work, ignore_errors=True)
        work.mkdir(parents=True)
        try:
            staged = {g: work / f"{g}.tif" for g in SMOD_GROUPS}
            sums = dict.fromkeys(SMOD_GROUPS, 0.0)
            pop_total = 0.0
            with rasterio.open(smod_path) as s, rasterio.open(pop_path) as p:
                if not same_grid(s, p):
                    raise ValueError(f"smod and pop grids differ for {year}")
                profile = staged_profile(p.profile, "float32", POP_NODATA)
                dsts = {g: rasterio.open(staged[g], "w", **profile) for g in SMOD_GROUPS}
                try:
                    for r0, n in strips(p.height):
                        w = Window(0, r0, p.width, n)
                        cls = s.read(1, window=w)
                        pop = p.read(1, window=w)
                        pop = np.where(pop == POP_NODATA, 0, pop).astype("float32")
                        pop_total += valid_sum(pop, None)
                        for g, classes in SMOD_GROUPS.items():
                            part = np.where(np.isin(cls, classes), pop, 0).astype("float32")
                            sums[g] += valid_sum(part, None)
                            dsts[g].write(part, 1, window=w)
                finally:
                    for d in dsts.values():
                        d.close()
            grouped = sum(sums.values())
            if pop_total > 0 and abs(grouped - pop_total) / pop_total > 1e-4:
                raise ValueError(
                    f"pop_by_smod {year}: groups add up to {grouped:,.0f}, "
                    f"population is {pop_total:,.0f}"
                )
            for g in SMOD_GROUPS:
                tmp_cog = work / f"{g}_cog.tif"
                write_cog(staged[g], tmp_cog, 3)
                outs[g].parent.mkdir(parents=True, exist_ok=True)
                shutil.move(tmp_cog, outs[g])
        finally:
            shutil.rmtree(work, ignore_errors=True)
            try:
                work.parent.rmdir()
            except OSError:
                pass
        shares = ", ".join(f"{g} {sums[g] / pop_total:.1%}" for g in SMOD_GROUPS) if pop_total else ""
        logger.info(f"pop_by_smod {year}: {shares}")

    # flow

    def main(self):
        logger = self.get_logger()
        logger.info(f"GHSL {RELEASE} {self.product}: epochs {self.years}")
        if self.product == DERIVED:
            res = self.run_tasks(self.split_population, [(y,) for y in self.years],
                                 name="pop_by_smod")
            self.log_run(res)
            failed = [r.args[0] for r in res if r.status_code != 0]
            if failed:
                raise RuntimeError(f"GHSL pop_by_smod failed for {failed}")
            return

        dl = self.run_tasks(self.download, [(y,) for y in self.years], name="download")
        self.log_run(dl)
        failed_downloads = [r.args[0] for r in dl if r.status_code != 0]
        for y in failed_downloads:
            logger.error(f"Download of {self.product} {y} failed; skipping that epoch")
        todo = [y for y in self.years if y not in failed_downloads]
        failed_conversions = []
        if todo:
            cv = self.run_tasks(self.convert, [(y,) for y in todo], name="convert")
            self.log_run(cv)
            failed_conversions = [r.args[0] for r in cv if r.status_code != 0]
        if not self.keep_raw:
            for y in todo:
                if y not in failed_conversions:
                    self.raw_zip(self.product, y).unlink(missing_ok=True)
            logger.info("Deleted converted zips (keep_raw = false)")
        if failed_downloads or failed_conversions:
            raise RuntimeError(
                f"GHSL {self.product} run incomplete: failed downloads {failed_downloads}; "
                f"failed conversions {failed_conversions}"
            )


try:
    from prefect import flow
except ImportError:
    pass
else:

    @flow
    def ghsl(config: GhslConfiguration):
        Ghsl(config).run(config.run)


if __name__ == "__main__":
    config = get_config(GhslConfiguration)
    Ghsl(config).run(config.run)
