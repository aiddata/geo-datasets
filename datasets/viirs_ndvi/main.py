"""
VIIRS NDVI (GEO-55): NOAA-20 VIIRS VJ113A3 v002 monthly 1 km vegetation
indices, as global monthly and yearly NDVI COGs in EPSG:4326 at 30 arc-seconds.

For each month: CMR search, download of the 284 HDF5 tiles, masking of each
tile by pixel reliability (cloud, cloud shadow and snow/ice dropped), a mosaic VRT in the
sinusoidal grid, and a warp to lat/lon (average resampling) written as a COG
without overviews. Each complete year is the per-pixel mean of its 12 months.

Product: https://doi.org/10.5067/VIIRS/VJ113A3.002
"""

import calendar
import os
import re
import shutil
import sys
from pathlib import Path
from typing import Optional

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from data_manager import BaseDatasetConfiguration, Dataset, get_config

sys.path.insert(0, str(Path(__file__).resolve().parent))
from mosaic import build_vrt, warp_to_gtiff  # noqa: E402
from tiles import tile_to_tif  # noqa: E402
from grid import parse_tile_hv  # noqa: E402
from yearly import yearly_mean  # noqa: E402

CMR_GRANULES_URL = "https://cmr.earthdata.nasa.gov/search/granules.json"
EXPECTED_TILES = 284
_WORK_DIR_NAME = re.compile(r"\d{6}|\d{4}_yearly")


def cmr_session() -> requests.Session:
    """A requests session that retries transient CMR failures."""
    session = requests.Session()
    retry = Retry(total=5, backoff_factor=2, status_forcelist=[429, 500, 502, 503, 504],
                  allowed_methods=["GET"])
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


def latest_tiles(h5s) -> tuple[list[Path], int]:
    """One file per h/v tile, the one with the newest production timestamp.

    NASA reprocessing leaves several files per tile; the production timestamp
    is the last dot-field before .h5. Returns (sorted files, duplicates ignored).
    """
    best: dict[tuple[int, int], Path] = {}
    for p in h5s:
        p = Path(p)
        hv = parse_tile_hv(p.name)
        if hv not in best or p.name > best[hv].name:
            best[hv] = p
    return sorted(best.values()), len(list(h5s)) - len(best)


def granule_url(granule: dict) -> Optional[str]:
    """The HTTPS .h5 download link of a CMR granule entry."""
    for link in granule.get("links", []):
        href = link.get("href", "")
        if href.startswith("https://") and href.endswith(".h5") and link.get("rel", "").endswith("data#"):
            return href
    return None


def month_range(year: int) -> list[tuple[int, str, str]]:
    """(month, start, end) CMR temporal bounds for each month of a year."""
    out = []
    for m in range(1, 13):
        last = calendar.monthrange(year, m)[1]
        out.append((m, f"{year}-{m:02d}-01T00:00:00Z", f"{year}-{m:02d}-{last:02d}T23:59:59Z"))
    return out


class ViirsNdviConfiguration(BaseDatasetConfiguration):
    # CMR short name and version; VJ113A3 = NOAA-20 (2018 onward)
    product: str = "VJ113A3"
    version: str = "002"
    # Comma-separated years. String, not list, so the Prefect run form
    # renders a text input rather than the array widget.
    years: str
    raw_dir: str
    process_dir: str
    output_dir: str
    # NASA Earthdata Login bearer token: gitignored .env locally, a Prefect
    # parameter when deployed
    earthdata_token: str
    keep_raw: bool = True
    overwrite_download: bool = False
    overwrite_processing: bool = False


class ViirsNdvi(Dataset):
    name = "VIIRS NDVI"

    def __init__(self, config: ViirsNdviConfiguration):
        self.product = config.product
        self.version = config.version
        self.years = [int(y.strip()) for y in config.years.split(",") if y.strip()]
        key = config.product.lower()
        self.raw_dir = Path(config.raw_dir) / key
        self.process_dir = Path(config.process_dir) / key
        self.output_dir = Path(config.output_dir) / key
        self.auth_headers = {"Authorization": f"Bearer {config.earthdata_token}"}
        self.keep_raw = config.keep_raw
        self.overwrite_download = config.overwrite_download
        self.overwrite_processing = config.overwrite_processing

    # ── paths ────────────────────────────────────────────────────────────────

    def raw_month_dir(self, year, month) -> Path:
        return self.raw_dir / f"{year}{month:02d}"

    def work_month_dir(self, year, month) -> Path:
        return self.process_dir / f"{year}{month:02d}"

    def monthly_path(self, year, month) -> Path:
        return self.output_dir / "monthly" / f"viirs_ndvi_{year}{month:02d}.tif"

    def yearly_path(self, year) -> Path:
        return self.output_dir / "yearly" / f"viirs_ndvi_{year}.tif"

    # ── search and download ──────────────────────────────────────────────────

    def search_month(self, year, month, start, end) -> list[str]:
        logger = self.get_logger()
        resp = cmr_session().get(
            CMR_GRANULES_URL,
            params={"short_name": self.product, "version": self.version,
                    "temporal[]": f"{start},{end}", "page_size": 2000},
            timeout=120,
        )
        resp.raise_for_status()
        entries = resp.json()["feed"]["entry"]
        hits = int(resp.headers.get("CMR-Hits", 0) or 0)
        if hits > len(entries):
            logger.warning(f"{year}-{month:02d}: CMR reports {hits} granules but returned "
                           f"{len(entries)} (pagination truncated)")
        urls = [u for u in (granule_url(g) for g in entries) if u]
        if len(entries) != len(urls):
            logger.warning(f"{year}-{month:02d}: {len(entries) - len(urls)} of {len(entries)} "
                           "CMR entries have no https .h5 URL")
        if urls and len(urls) < EXPECTED_TILES:
            logger.warning(f"{year}-{month:02d}: {len(urls)} tiles, expected {EXPECTED_TILES}")
        return urls

    def download(self, url: str, dst: Path):
        logger = self.get_logger()
        dst = Path(dst)
        if dst.exists() and not self.overwrite_download:
            return
        dst.parent.mkdir(parents=True, exist_ok=True)
        # Stream to a sibling .part and rename into place, so dst is never partial.
        # Only this tile's own .part is touched: other tiles download in parallel here.
        part = dst.with_name(dst.name + ".part")
        part.unlink(missing_ok=True)
        try:
            with requests.get(url, headers=self.auth_headers, stream=True, timeout=300) as r:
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

    def build_download_list(self, year: int) -> tuple[list[tuple[str, Path]], dict[int, str]]:
        """((url, destination) for every tile still to fetch, {month: reason} for incomplete months).

        A month with 0 < tiles < EXPECTED_TILES is incomplete; its tiles are still
        downloaded so a later run can finish it cheaply. A month with no tiles is
        just not published yet.
        """
        tasks = []
        incomplete: dict[int, str] = {}
        for month, start, end in month_range(year):
            if self.monthly_path(year, month).exists() and not self.overwrite_processing:
                continue
            urls = self.search_month(year, month, start, end)
            if 0 < len(urls) < EXPECTED_TILES:
                incomplete[month] = f"{len(urls)} tiles listed, expected {EXPECTED_TILES}"
            for url in urls:
                tasks.append((url, self.raw_month_dir(year, month) / Path(url).name))
        return tasks, incomplete

    def download_year(self, year: int) -> dict[int, str]:
        """Download a year's tiles; returns {month: reason} for months that must be skipped.

        Reasons: too few tiles listed by CMR, or failed tile downloads.
        """
        logger = self.get_logger()
        downloads, skip = self.build_download_list(year)
        logger.info(f"{year}: {len(downloads)} tiles to fetch or check")
        if not downloads:
            return skip
        dl = self.run_tasks(self.download, downloads, name=f"download_{year}")
        self.log_run(dl)
        month_of = {self.raw_month_dir(year, m): m for m in range(1, 13)}
        failed: dict[int, int] = {}
        # run_tasks returns failed tasks as results (status_code != 0) instead of raising
        for result in dl:
            if result.status_code != 0:
                month = month_of[Path(result.args[1]).parent]
                failed[month] = failed.get(month, 0) + 1
        for month, count in failed.items():
            reason = f"{count} downloads failed"
            skip[month] = f"{skip[month]}; {reason}" if month in skip else reason
        return skip

    @staticmethod
    def write_cog(src: Path, dst: Path):
        """Copy src to a COG (no overviews: GeoQuery reads full resolution only) and validate it."""
        from rasterio.shutil import copy as rio_copy
        from rio_cogeo.cogeo import cog_validate

        rio_copy(src, dst, driver="COG", compress="LZW", predictor=3, OVERVIEWS="NONE", BIGTIFF="IF_SAFER")
        # the "recommend internal overviews" warning is expected: we write none on purpose
        result = cog_validate(str(dst))
        if not result[0]:
            raise RuntimeError(f"Invalid COG {dst}: {result[1]}")

    def clean_stale(self):
        """Remove leftovers of a killed run; safe because it runs once, before any tasks."""
        logger = self.get_logger()
        if self.raw_dir.exists():
            for part in self.raw_dir.rglob("*.part"):
                part.unlink(missing_ok=True)
                logger.info(f"Removed stale {part}")
        if self.process_dir.exists():
            for d in self.process_dir.iterdir():
                if d.is_dir() and _WORK_DIR_NAME.fullmatch(d.name):
                    shutil.rmtree(d, ignore_errors=True)
                    logger.info(f"Removed stale work directory {d}")

    # ── processing ───────────────────────────────────────────────────────────

    def process_month(self, year: int, month: int):
        """Tiles of one month -> one monthly COG."""
        logger = self.get_logger()
        out = self.monthly_path(year, month)
        if out.exists() and not self.overwrite_processing:
            logger.info(f"Exists, skipping: {out}")
            return
        raw = self.raw_month_dir(year, month)
        h5s, ignored = latest_tiles(sorted(raw.glob("*.h5")))
        if not h5s:
            logger.info(f"{year}-{month:02d}: no tiles downloaded, skipping")
            return
        if ignored:
            logger.info(f"{year}-{month:02d}: ignored {ignored} older duplicate tile files")

        work = self.work_month_dir(year, month)
        if work.exists():
            shutil.rmtree(work)
        work.mkdir(parents=True)
        try:
            tifs = []
            for h5 in h5s:
                h, v = parse_tile_hv(h5.name)
                tif = work / f"h{h:02d}v{v:02d}.tif"
                tile_to_tif(h5, tif)
                tifs.append(tif)
            vrt = work / "mosaic.vrt"
            build_vrt(tifs, vrt)
            staged = work / "warped.tif"
            warp_to_gtiff(vrt, staged)
            tmp_cog = work / "out.tif"
            self.write_cog(staged, tmp_cog)
            out.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(tmp_cog, out)
            logger.info(f"Wrote {out} from {len(tifs)} tiles")
        finally:
            shutil.rmtree(work, ignore_errors=True)
        if not self.keep_raw:
            shutil.rmtree(raw)
            logger.info(f"Deleted raw tiles for {year}-{month:02d}")

    def process_year(self, year: int):
        """Mean of the 12 monthly COGs, if all exist."""
        logger = self.get_logger()
        out = self.yearly_path(year)
        if out.exists() and not self.overwrite_processing:
            logger.info(f"Exists, skipping: {out}")
            return
        months = [self.monthly_path(year, m) for m in range(1, 13)]
        missing = [p.name for p in months if not p.exists()]
        if missing:
            logger.info(f"{year}: {len(missing)} monthly files missing, no yearly file")
            return
        work = self.process_dir / f"{year}_yearly"
        work.mkdir(parents=True, exist_ok=True)
        try:
            staged = work / "yearly.tif"
            yearly_mean(months, staged)
            tmp_cog = work / "out.tif"
            self.write_cog(staged, tmp_cog)
            out.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(tmp_cog, out)
            logger.info(f"Wrote {out}")
        finally:
            shutil.rmtree(work, ignore_errors=True)

    def main(self):
        logger = self.get_logger()
        self.process_dir.mkdir(parents=True, exist_ok=True)
        self.clean_stale()

        # One year at a time, so raw tiles never pile up for more than a year
        for year in self.years:
            logger.info(f"=== {year}: search and download ===")
            skipped = self.download_year(year)
            for month, reason in sorted(skipped.items()):
                logger.warning(f"{year}-{month:02d}: {reason}, skipping this month (it would have holes)")

            logger.info(f"=== {year}: months ===")
            months = [(year, m) for m in range(1, 13) if m not in skipped]
            if months:
                mo = self.run_tasks(self.process_month, months, name=f"process_month_{year}")
                self.log_run(mo)

            logger.info(f"=== {year}: yearly ===")
            yr = self.run_tasks(self.process_year, [(year,)], name=f"process_year_{year}")
            self.log_run(yr)


try:
    from prefect import flow
except ImportError:
    pass
else:

    @flow
    def viirs_ndvi(config: ViirsNdviConfiguration):
        ViirsNdvi(config).run(config.run)


if __name__ == "__main__":
    import os

    import dotenv

    dotenv.load_dotenv()
    config = get_config(ViirsNdviConfiguration)
    config.earthdata_token = os.environ.get("earthdata_token", config.earthdata_token)
    ViirsNdvi(config).run(config.run)
