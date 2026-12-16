"""
Landslide susceptibility (GEO-234): NASA's global landslide susceptibility map
(Stanley & Kirschbaum 2017), published as a COG for GeoQuery.

The source is one static int8 GeoTIFF at 30 arc-seconds, 60S-72N, with class 0
water and 1-5 very low to very high susceptibility (nodata 127). The flow
downloads it, checks it is the file we expect (so a silently changed upstream
file can't get through), and copies it to a COG without overviews.

Paper: https://doi.org/10.1007/s11069-017-2757-y
"""

import os
import shutil
from pathlib import Path

import numpy as np
import rasterio
import requests
from data_manager import BaseDatasetConfiguration, Dataset, get_config
from rasterio.windows import Window

OUTPUT_NAME = "landslide_susceptibility_2017.tif"
EXPECTED = {"dtype": "int8", "nodata": 127, "width": 43200, "height": 15841,
            "res": 1 / 120, "left": -180.0, "top": 72.00006000333326}
VALID_VALUES = {0, 1, 2, 3, 4, 5, 127}
STRIP_ROWS = 1024


def validate_source(path, expected=EXPECTED) -> None:
    """Raise ValueError listing every way the raster differs from `expected`."""
    problems = []
    with rasterio.open(path) as s:
        if s.count != 1:
            problems.append(f"band count {s.count}, expected 1")
        if s.dtypes[0] != expected["dtype"]:
            problems.append(f"dtype {s.dtypes[0]}, expected {expected['dtype']}")
        if s.nodata != expected["nodata"]:
            problems.append(f"nodata {s.nodata}, expected {expected['nodata']}")
        if s.crs is None or s.crs.to_epsg() != 4326:
            problems.append(f"CRS {s.crs}, expected EPSG:4326")
        if (s.width, s.height) != (expected["width"], expected["height"]):
            problems.append(f"size {s.width}x{s.height}, expected {expected['width']}x{expected['height']}")
        t, res = s.transform, expected["res"]
        if not (abs(t.a - res) < 1e-9 and abs(t.e + res) < 1e-9
                and abs(t.c - expected["left"]) < 1e-6 and abs(t.f - expected["top"]) < 1e-6):
            problems.append(f"grid {tuple(t)[:6]} does not match the expected 30 arc-second grid")
        if not problems:
            found = set()
            for row in range(0, s.height, STRIP_ROWS):
                window = Window(0, row, s.width, min(STRIP_ROWS, s.height - row))
                found.update(np.unique(s.read(1, window=window)).tolist())
            bad = sorted(found - VALID_VALUES)
            if bad:
                problems.append(f"unexpected values {bad[:10]}")
    if problems:
        raise ValueError(f"{path}: " + "; ".join(problems))


def write_cog(src: Path, dst: Path) -> None:
    """Copy src to a COG without overviews and validate it; raise if invalid."""
    from rasterio.shutil import copy as rio_copy
    from rio_cogeo.cogeo import cog_validate

    rio_copy(src, dst, driver="COG", compress="LZW", OVERVIEWS="NONE", BIGTIFF="IF_SAFER")
    # "recommend internal overviews" is expected: none on purpose
    result = cog_validate(str(dst))
    if not result[0]:
        raise RuntimeError(f"Invalid COG {dst}: {result[1]}")


class LandslideSusceptibilityConfiguration(BaseDatasetConfiguration):
    source_url: str = "https://gpm.nasa.gov/sites/default/files/downloads/global-landslide-susceptibility-map-2-27-23.tif"
    raw_dir: str
    output_dir: str
    overwrite_download: bool = False
    overwrite_processing: bool = False


class LandslideSusceptibility(Dataset):
    name = "Landslide Susceptibility"

    def __init__(self, config: LandslideSusceptibilityConfiguration):
        self.source_url = config.source_url
        self.raw_path = Path(config.raw_dir) / Path(config.source_url).name
        self.output_path = Path(config.output_dir) / OUTPUT_NAME
        self.overwrite_download = config.overwrite_download
        self.overwrite_processing = config.overwrite_processing
        self.expected = EXPECTED

    def download(self):
        logger = self.get_logger()
        dst = self.raw_path
        if dst.exists() and not self.overwrite_download:
            logger.info(f"Exists, skipping download: {dst}")
            return
        dst.parent.mkdir(parents=True, exist_ok=True)
        part = dst.with_name(dst.name + ".part")
        part.unlink(missing_ok=True)
        try:
            with requests.get(self.source_url, stream=True, timeout=300) as r:
                r.raise_for_status()
                expected = int(r.headers.get("Content-Length", 0))
                written = 0
                with open(part, "wb") as f:
                    for chunk in r.iter_content(chunk_size=1024 * 1024 * 8):
                        f.write(chunk)
                        written += len(chunk)
            if expected and written != expected:
                raise IOError(f"Incomplete download of {self.source_url}: {written} of {expected} bytes")
            os.replace(part, dst)
        except BaseException:
            part.unlink(missing_ok=True)
            raise
        logger.info(f"Downloaded {dst}")

    def process(self):
        logger = self.get_logger()
        out = self.output_path
        if out.exists() and not self.overwrite_processing:
            logger.info(f"Exists, skipping: {out}")
            return
        validate_source(self.raw_path, self.expected)
        out.parent.mkdir(parents=True, exist_ok=True)
        tmp = out.with_name(out.name + ".tmp.tif")
        try:
            write_cog(self.raw_path, tmp)
            shutil.move(tmp, out)
        finally:
            tmp.unlink(missing_ok=True)
        logger.info(f"Wrote {out}")

    def main(self):
        self.download()
        self.process()


try:
    from prefect import flow
except ImportError:
    pass
else:

    @flow
    def landslide_susceptibility(config: LandslideSusceptibilityConfiguration):
        LandslideSusceptibility(config).run(config.run)


if __name__ == "__main__":
    config = get_config(LandslideSusceptibilityConfiguration)
    LandslideSusceptibility(config).run(config.run)
