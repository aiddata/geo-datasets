"""
IBTrACS cyclone tracks (GEO-236): NOAA IBTrACS v04r01 best tracks as a GeoPackage
of track segments (one per consecutive pair of points, main tracks only, seasons
since `start_season`) for GeoQuery's ibtracs_v04r01_dynamic_filter_and_agg.

The source file is updated in place several times a week, so every run
re-downloads it and rewrites the GeoPackage.
"""

import os
import sqlite3
import sys
from pathlib import Path

import requests
from data_manager import BaseDatasetConfiguration, Dataset, get_config

sys.path.insert(0, str(Path(__file__).resolve().parent))
from segments import build_segments, read_storms  # noqa: E402

TABLE_NAME = "ibtracs_segments"
OUTPUT_NAME = "ibtracs_v04r01_segments.gpkg"


def check_rtree(path) -> None:
    """Raise unless the GeoPackage has the R-tree GeoQuery's processor relies on."""
    with sqlite3.connect(str(path)) as conn:
        row = conn.execute(
            "SELECT column_name FROM gpkg_geometry_columns WHERE table_name = ?", (TABLE_NAME,)
        ).fetchone()
        geom_col = row[0] if row else "geom"
        found = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name = ?", (f"rtree_{TABLE_NAME}_{geom_col}",)
        ).fetchone()
    if not found:
        raise RuntimeError(f"{path} has no spatial index rtree_{TABLE_NAME}_{geom_col}")


class IbtracsConfiguration(BaseDatasetConfiguration):
    source_url: str = (
        "https://www.ncei.noaa.gov/data/international-best-track-archive-for-climate-stewardship-ibtracs"
        "/v04r01/access/netcdf/IBTrACS.ALL.v04r01.nc"
    )
    raw_dir: str
    output_dir: str
    # Seasons before this are unreliable (pre-satellite) and left out
    start_season: int = 1980
    # Sanity range for the segment count (300,359 on 2026-12-16)
    min_segments: int = 200_000
    max_segments: int = 500_000
    keep_raw: bool = True


class Ibtracs(Dataset):
    name = "IBTrACS Cyclones"

    def __init__(self, config: IbtracsConfiguration):
        self.source_url = config.source_url
        self.nc_path = Path(config.raw_dir) / Path(config.source_url).name
        self.output_path = Path(config.output_dir) / OUTPUT_NAME
        self.start_season = config.start_season
        self.min_segments = config.min_segments
        self.max_segments = config.max_segments
        self.keep_raw = config.keep_raw

    def download(self):
        """Always re-download: the file is updated in place several times a week."""
        logger = self.get_logger()
        self.nc_path.parent.mkdir(parents=True, exist_ok=True)
        part = self.nc_path.with_name(self.nc_path.name + ".part")
        part.unlink(missing_ok=True)
        try:
            with requests.get(self.source_url, stream=True, timeout=600) as r:
                r.raise_for_status()
                expected = int(r.headers.get("Content-Length", 0))
                written = 0
                with open(part, "wb") as f:
                    for chunk in r.iter_content(chunk_size=1024 * 1024 * 8):
                        f.write(chunk)
                        written += len(chunk)
            if expected and written != expected:
                raise IOError(f"Incomplete download of {self.source_url}: {written} of {expected} bytes")
            os.replace(part, self.nc_path)
        except BaseException:
            part.unlink(missing_ok=True)
            raise
        logger.info(f"Downloaded {self.nc_path.name} ({written} bytes)")

    def build(self) -> int:
        logger = self.get_logger()
        gdf = build_segments(read_storms(self.nc_path, self.start_season))
        n = len(gdf)
        if not self.min_segments <= n <= self.max_segments:
            raise ValueError(
                f"{n} segments since {self.start_season} is outside "
                f"[{self.min_segments}, {self.max_segments}]; check the source file"
            )
        self.output_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.output_path.with_name(self.output_path.stem + ".tmp.gpkg")
        tmp.unlink(missing_ok=True)
        try:
            gdf.to_file(tmp, layer=TABLE_NAME, driver="GPKG", promote_to_multi=True)
            check_rtree(tmp)
            os.replace(tmp, self.output_path)
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise
        logger.info(f"Wrote {n} segments from {gdf['sid'].nunique()} storms to {self.output_path}")
        return n

    def main(self):
        self.download()
        self.build()
        if not self.keep_raw:
            self.nc_path.unlink(missing_ok=True)


try:
    from prefect import flow
except ImportError:
    pass
else:

    @flow
    def ibtracs(config: IbtracsConfiguration):
        Ibtracs(config).run(config.run)


if __name__ == "__main__":
    config = get_config(IbtracsConfiguration)
    Ibtracs(config).run(config.run)
