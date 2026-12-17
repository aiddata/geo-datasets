"""
SPEI (GEO-235): SPEIbase global Standardised Precipitation-Evapotranspiration
Index, monthly at 0.5 degrees, as one COG per month for each timescale.

Months before `ingest_start_year` are written to a sibling folder
(speiNN_1901_YYYY) outside the GeoQuery ingest path, so they exist on disk but
aren't processed until moved in.

Note: SPEIbase v2.6-v2.12 misapply the PET mm/day -> mm/month conversion
(most visible in arid regions); re-run with the corrected release when it
is published (change `version`).
"""

import os
import shutil
import sys
from pathlib import Path

import h5py
import requests
from data_manager import BaseDatasetConfiguration, Dataset, get_config

sys.path.insert(0, str(Path(__file__).resolve().parent))
from spei_nc import check_grid, decode_months, north_up, write_gtiff  # noqa: E402


def write_cog(src: Path, dst: Path) -> None:
    """Copy src to a COG without overviews and validate it; raise if invalid."""
    from rasterio.shutil import copy as rio_copy
    from rio_cogeo.cogeo import cog_validate

    rio_copy(src, dst, driver="COG", compress="LZW", predictor=3, OVERVIEWS="NONE")
    result = cog_validate(str(dst))  # "recommend internal overviews" is expected
    if not result[0]:
        raise RuntimeError(f"Invalid COG {dst}: {result[1]}")


class SpeiConfiguration(BaseDatasetConfiguration):
    # SPEIbase release, as in the download URL (spei_database_2_11)
    version: str = "2_11"
    # Comma-separated timescales in months (string for the Prefect form)
    timescales: str = "3,12"
    base_url: str = "https://spei.csic.es/spei_database_{version}/nc"
    raw_dir: str
    output_dir: str
    # Months from this year on go to the ingested folder; earlier ones to speiNN_1901_<year-1>
    ingest_start_year: int = 1981
    keep_raw: bool = True
    overwrite_download: bool = False
    overwrite_processing: bool = False


class Spei(Dataset):
    name = "SPEI"

    def __init__(self, config: SpeiConfiguration):
        self.version = config.version
        self.timescales = [int(t) for t in config.timescales.split(",") if t.strip()]
        self.base_url = config.base_url.format(version=config.version)
        self.raw_dir = Path(config.raw_dir) / f"v{config.version}"
        self.output_dir = Path(config.output_dir) / f"v{config.version}"
        self.ingest_start_year = config.ingest_start_year
        self.keep_raw = config.keep_raw
        self.overwrite_download = config.overwrite_download
        self.overwrite_processing = config.overwrite_processing

    # paths

    def nc_path(self, ts: int) -> Path:
        return self.raw_dir / f"spei{ts:02d}.nc"

    def cog_path(self, ts: int, year: int, month: int) -> Path:
        folder = f"spei{ts:02d}" if year >= self.ingest_start_year else f"spei{ts:02d}_1901_{self.ingest_start_year - 1}"
        return self.output_dir / folder / f"spei{ts:02d}_{year}{month:02d}.tif"

    # download

    def download(self, ts: int):
        logger = self.get_logger()
        dst = self.nc_path(ts)
        if dst.exists() and not self.overwrite_download:
            logger.info(f"Exists, skipping download: {dst}")
            return
        url = f"{self.base_url}/{dst.name}"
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
                raise IOError(f"Incomplete download of {url}: {written} of {expected} bytes")
            os.replace(part, dst)
        except BaseException:
            part.unlink(missing_ok=True)
            raise
        logger.info(f"Downloaded {dst.name}")

    # conversion

    def years_in_file(self, ts: int) -> list[int]:
        with h5py.File(self.nc_path(ts), "r") as f:
            return sorted({y for y, _ in decode_months(f["time"][()])})

    def convert_year(self, ts: int, year: int):
        """Write the COGs of one timescale and year (months already written are skipped)."""
        logger = self.get_logger()
        work = self.raw_dir / "work" / f"spei{ts:02d}_{year}"
        if work.exists():
            shutil.rmtree(work)
        work.mkdir(parents=True)
        written = 0
        try:
            with h5py.File(self.nc_path(ts), "r") as f:
                check_grid(f["lat"][()], f["lon"][()])
                months = decode_months(f["time"][()])
                for i, (y, m) in enumerate(months):
                    if y != year:
                        continue
                    out = self.cog_path(ts, y, m)
                    if out.exists() and not self.overwrite_processing:
                        continue
                    staged, tmp_cog = work / f"{m:02d}.tif", work / f"{m:02d}_cog.tif"
                    write_gtiff(north_up(f["spei"][i]), staged)
                    write_cog(staged, tmp_cog)
                    out.parent.mkdir(parents=True, exist_ok=True)
                    shutil.move(tmp_cog, out)
                    written += 1
        finally:
            shutil.rmtree(work, ignore_errors=True)
            try:
                work.parent.rmdir()  # only if empty; other tasks may still be using it
            except OSError:
                pass
        logger.info(f"spei{ts:02d} {year}: wrote {written} months")

    def main(self):
        logger = self.get_logger()
        dl = self.run_tasks(self.download, [(ts,) for ts in self.timescales], name="download")
        self.log_run(dl)
        failed_downloads = [r.args[0] for r in dl if r.status_code != 0]
        for ts in failed_downloads:
            logger.error(f"Download of spei{ts:02d} failed; skipping that timescale")
        jobs = [(ts, y) for ts in self.timescales if ts not in failed_downloads
                for y in self.years_in_file(ts)]
        failed_conversions = []
        if jobs:
            logger.info(f"{len(jobs)} timescale-years to convert")
            cv = self.run_tasks(self.convert_year, jobs, name="convert")
            self.log_run(cv)
            failed_conversions = [r for r in cv if r.status_code != 0]
        if failed_downloads or failed_conversions:
            raise RuntimeError(
                f"SPEI run incomplete: failed downloads (timescales) {failed_downloads}; "
                f"{len(failed_conversions)} failed conversions"
            )
        if not self.keep_raw:
            for ts in self.timescales:
                self.nc_path(ts).unlink(missing_ok=True)
            logger.info("Deleted NetCDFs (keep_raw = false)")


try:
    from prefect import flow
except ImportError:
    pass
else:

    @flow
    def spei(config: SpeiConfiguration):
        Spei(config).run(config.run)


if __name__ == "__main__":
    config = get_config(SpeiConfiguration)
    Spei(config).run(config.run)
