"""
Kummu et al. (2025) downscaled global GDP per capita and total GDP (PPP), 1990-2024

https://doi.org/10.5281/zenodo.18429133 (data, v4)
https://doi.org/10.1038/s41597-025-04487-x (paper)

Downloads two multiband GeoTIFFs from Zenodo, one band per year, and writes
each year as its own COG:

- GDP per capita (PPP, 2021 international dollars), downscaled from admin 2,
  at 5 arc-minutes (its finest), yearly 1990-2024
  (rast_adm2_gdp_perCapita_1990_2024.tif)
- total GDP (PPP, 2021 international dollars): admin 2 GDP per capita times
  gridded population, at 30 arc-seconds (its finest), for 1990, 1995, ...,
  2020 and 2024 (rast_gdpTot_1990_2024_30arcsec.tif; 2024 uses 2025
  population)
"""
import hashlib
import tempfile
from pathlib import Path

import rasterio
import requests
from rasterio.shutil import copy as rio_copy
from rasterio.windows import Window
from pydantic import field_validator

from data_manager import BaseDatasetConfiguration, Dataset, get_config

# rows read at a time when copying a band
STRIP_ROWS = 2048

ZENODO_FILES = "https://zenodo.org/api/records/{record}/files/{name}/content"

# variable -> (source file in the Zenodo record, the years of its bands in order)
VARIABLES = {
    "gdp_per_capita": (
        "rast_adm2_gdp_perCapita_1990_2024.tif",
        list(range(1990, 2025)),
    ),
    "gdp_total": (
        "rast_gdpTot_1990_2024_30arcsec.tif",
        [1990, 1995, 2000, 2005, 2010, 2015, 2020, 2024],
    ),
}


class KummuGDPConfiguration(BaseDatasetConfiguration):
    raw_dir: str
    output_dir: str
    zenodo_record: str = "18429133"
    # MD5s published on the Zenodo record, keyed like VARIABLES; empty skips
    # the check for that file
    md5_gdp_per_capita: str = ""
    md5_gdp_total: str = ""
    overwrite_download: bool = False
    overwrite_processing: bool = False

    @field_validator("raw_dir", "output_dir")
    @classmethod
    def validate_path(cls, f: str) -> Path:
        return Path(f)


class KummuGDP(Dataset):

    name = "Kummu GDP"

    def __init__(self, config: KummuGDPConfiguration):
        self.config = config
        self.raw_dir = config.raw_dir
        self.output_dir = config.output_dir
        self.md5 = {
            "gdp_per_capita": config.md5_gdp_per_capita,
            "gdp_total": config.md5_gdp_total,
        }
        self.overwrite_download = config.overwrite_download
        self.overwrite_processing = config.overwrite_processing

    def download(self, variable: str):
        """Download one source file, checking it against its MD5 if one is set."""
        logger = self.get_logger()

        name, _ = VARIABLES[variable]
        path = self.raw_dir / name
        if path.exists() and not self.overwrite_download:
            logger.info(f"Download exists, skipping: {path}")
            return

        url = ZENODO_FILES.format(record=self.config.zenodo_record, name=name)
        logger.info(f"Downloading {url}")
        md5 = hashlib.md5()
        with self.tmp_to_dst_file(path, make_dst_dir=True, tmp_dir=self.raw_dir) as tmp:
            with requests.get(url, stream=True, timeout=120) as r:
                r.raise_for_status()
                with open(tmp, "wb") as f:
                    for chunk in r.iter_content(chunk_size=1024 * 1024 * 8):
                        f.write(chunk)
                        md5.update(chunk)

            expected = self.md5[variable]
            if expected and md5.hexdigest() != expected:
                raise ValueError(
                    f"MD5 mismatch for {name}: expected {expected}, got {md5.hexdigest()}"
                )
        logger.info(f"Downloaded {path}")

    def output_path(self, variable: str, year: int) -> Path:
        return self.output_dir / variable / f"kummu_{variable}_{year}.tif"

    def write_year(self, variable: str, year: int):
        """Write one year's band of a source file as a single-band COG."""
        logger = self.get_logger()

        out = self.output_path(variable, year)
        if out.exists() and not self.overwrite_processing:
            logger.info(f"Exists, skipping: {out}")
            return

        name, years = VARIABLES[variable]
        src_path = self.raw_dir / name

        # The 30 arc-second rasters are 43,200 x 21,600 cells, too big to read
        # a band at once: copy the band in strips to a tiled GeoTIFF, then
        # convert that to a COG (the COG driver can't be written in pieces)
        with tempfile.TemporaryDirectory(dir=self.raw_dir) as work:
            staged = Path(work) / "band.tif"
            with rasterio.open(src_path) as src:
                if src.count != len(years):
                    raise ValueError(
                        f"{name} has {src.count} bands; expected one per year in {years}"
                    )
                band = self.band_for(src, years, year)
                meta = src.meta.copy()
                meta.update(
                    count=1, driver="GTiff", tiled=True, blockxsize=512,
                    blockysize=512, compress="LZW", BIGTIFF="IF_SAFER",
                )
                with rasterio.open(staged, "w", **meta) as dst:
                    for row in range(0, src.height, STRIP_ROWS):
                        window = Window(0, row, src.width, min(STRIP_ROWS, src.height - row))
                        dst.write(src.read(band, window=window), 1, window=window)

            with self.tmp_to_dst_file(out, make_dst_dir=True, validate_cog=True) as tmp:
                rio_copy(staged, tmp, driver="COG", compress="LZW", BIGTIFF="IF_SAFER")
        logger.info(f"Wrote {out}")

    def band_for(self, src, years: list, year: int) -> int:
        """The band holding `year`: by the bands' descriptions if they name
        years (Zenodo doesn't state the order), else in the order of `years`."""
        described = [d for d in src.descriptions if d]
        if len(described) == src.count:
            for band, desc in enumerate(src.descriptions, start=1):
                if str(year) in desc:
                    return band
            raise ValueError(f"No band of {src.name} is described as {year}: {src.descriptions}")
        return years.index(year) + 1

    def main(self):
        logger = self.get_logger()

        logger.info("Downloading source rasters")
        dl_run = self.run_tasks(self.download, [(v,) for v in VARIABLES])
        self.log_run(dl_run)

        logger.info("Writing a raster per year")
        tasks = [(v, y) for v, (_, years) in VARIABLES.items() for y in years]
        write_run = self.run_tasks(self.write_year, tasks)
        self.log_run(write_run)


try:
    from prefect import flow
except ImportError:
    pass
else:

    @flow
    def kummu_gdp(config: KummuGDPConfiguration):
        KummuGDP(config).run(config.run)


if __name__ == "__main__":
    config = get_config(KummuGDPConfiguration)
    KummuGDP(config).run(config.run)
