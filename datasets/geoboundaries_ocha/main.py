"""
UN OCHA administrative boundaries (COD-AB), via geoBoundaries' gbOCHA product

https://www.geoboundaries.org/api?product=gbOCHA

geoBoundaries republishes OCHA's Common Operational Datasets for
administrative boundaries (COD-AB, from HDX) with its standard fields
(shapeName, shapeISO, shapeID, shapeGroup, shapeType). Unlike gbOpen, gbOCHA
has no numbered releases: the API serves only "current", and each download URL
points into an immutable snapshot, whose hash the flow records so a run can be
traced to exactly what it downloaded.

Writes, per country and level: the GeoPackage, geoBoundaries' raw metadata
JSON, and a GeoQuery ingest JSON.
"""
import json
import re
from pathlib import Path

import geopandas as gpd
import requests
import shapely
from pydantic import field_validator

from data_manager import BaseDatasetConfiguration, Dataset, get_config

API_URL = "https://www.geoboundaries.org/api/current/gbOCHA/ALL/ALL/"
SNAPSHOT = re.compile(r"/snapshots/([0-9a-f]{64})/")


class geoBoundariesOCHAConfiguration(BaseDatasetConfiguration):
    output_dir: str
    ingest_dir: str = "/data/boundaries/geoboundaries_ocha"
    # Comma-separated ISO3 codes (e.g. "AFG,GHA"); empty means all countries.
    # A string, not a list: the Prefect run form's array widget submits the
    # form when "add item" is pressed.
    dl_iso3_list: str = ""
    skip_existing: bool = True

    @field_validator("output_dir")
    @classmethod
    def validate_path(cls, f: str) -> Path:
        return Path(f)


class geoBoundariesOCHA(Dataset):

    name = "geoBoundaries OCHA"

    def __init__(self, config: geoBoundariesOCHAConfiguration):
        self.config = config
        self.output_dir = config.output_dir
        self.ingest_dir = Path(config.ingest_dir)
        self.skip_existing = config.skip_existing
        self.dl_iso3_list = [
            code.strip().upper() for code in config.dl_iso3_list.split(",") if code.strip()
        ]
        self.snapshot = None  # set by prepare()
        self.output_path = None  # <output_dir>/<snapshot[:12]>, set by prepare()

    def prepare(self) -> list:
        logger = self.get_logger()

        logger.info(f"Fetching gbOCHA index from {API_URL}")
        response = requests.get(API_URL, timeout=120)
        response.raise_for_status()
        items = response.json()

        # Every item should come from one snapshot; refuse a mixed index rather
        # than label a run with the wrong one
        snapshots = {SNAPSHOT.search(i["gpkgDownloadURL"]).group(1) for i in items}
        if len(snapshots) != 1:
            raise ValueError(f"gbOCHA index spans {len(snapshots)} snapshots: {sorted(snapshots)}")
        self.snapshot = snapshots.pop()
        self.output_path = self.output_dir / self.snapshot[:12]
        self.output_path.mkdir(parents=True, exist_ok=True)
        logger.info(f"gbOCHA snapshot {self.snapshot}: {len(items)} boundaries")

        if self.dl_iso3_list:
            items = [i for i in items if i["boundaryISO"] in self.dl_iso3_list]
        items = sorted(items, key=lambda i: (i["boundaryISO"], i["boundaryType"]))
        logger.info(f"{len(items)} boundaries to download")
        return [(i,) for i in items]

    def download_item(self, item: dict):
        logger = self.get_logger()

        iso3 = item["boundaryISO"]
        level = item["boundaryType"]
        fc_name = f"gbOCHA_{iso3}_{level}"
        url = item["gpkgDownloadURL"]
        gpkg_path = self.output_path / Path(url).name
        raw_meta_path = gpkg_path.with_name(f"raw_{gpkg_path.stem}.json")
        ingest_path = gpkg_path.with_suffix(".json")

        if self.skip_existing and gpkg_path.exists() and ingest_path.exists():
            logger.info(f"Skipping existing: {fc_name}")
            return

        logger.info(f"Downloading {fc_name}: {url}")
        tmp = gpkg_path.with_suffix(".tmp.gpkg")
        with requests.get(url, stream=True, timeout=300) as r:
            r.raise_for_status()
            with open(tmp, "wb") as f:
                for chunk in r.iter_content(chunk_size=1024 * 1024):
                    f.write(chunk)
        tmp.replace(gpkg_path)

        gdf = gpd.read_file(gpkg_path)
        if "shapeName" not in gdf.columns:
            logger.warning(f"{fc_name} has no shapeName field; features will be unnamed")

        with open(raw_meta_path, "w") as f:
            json.dump(item, f, indent=4)

        meta = self.build_metadata(item, fc_name, gpkg_path.name)
        meta["spatial_extent"] = shapely.box(*gdf.total_bounds).wkt
        with open(ingest_path, "w") as f:
            json.dump(meta, f, indent=4)

        logger.info(f"Wrote {fc_name} ({len(gdf)} features)")

    def build_metadata(self, item: dict, fc_name: str, gpkg_name: str) -> dict:
        iso3 = item["boundaryISO"]
        level = item["boundaryType"]
        return {
            "active": False,
            "public": True,
            "name": fc_name,
            "path": str(self.ingest_dir / self.snapshot[:12] / gpkg_name),
            "file_extension": ".gpkg",
            "title": f"UN OCHA COD-AB - {item['boundaryName']} {level}",
            "description": (
                f"This feature collection represents the {level} level boundaries for "
                f"{item['boundaryName']} ({iso3}) from UN OCHA's Common Operational Dataset "
                "for administrative boundaries (COD-AB), as standardized by geoBoundaries."
            ),
            "details": (
                f"From geoBoundaries' gbOCHA snapshot {self.snapshot}. OCHA status: "
                f"{item.get('validationStatus') or 'unknown'}. Source: {item.get('boundarySourceURL')}"
            ),
            "tags": ["ocha", "cod-ab", "geoboundaries", "administrative", "boundary", "humanitarian"],
            "citation": item.get("attribution") or "",
            "source_name": item.get("boundarySource") or "UN OCHA",
            "source_url": item.get("boundarySourceURL") or "https://data.humdata.org",
            "license": item.get("boundaryLicense") or "",
            "license_url": item.get("licenseSource") or "",
            "other": item.copy(),
            "ingest_src": "geoquery_automated",
            "is_global": False,
            "group_name": f"gbocha_{iso3.lower()}",
            "group_title": f"{item['boundaryName']} - UN OCHA COD-AB",
            "group_class": "parent" if level == "ADM0" else "child",
            "group_level": int(level[3:]),
        }

    def main(self):
        logger = self.get_logger()

        items = self.prepare()

        logger.info("Running gbOCHA download")
        dl_run = self.run_tasks(self.download_item, items)
        self.log_run(dl_run)


try:
    from prefect import flow
except ImportError:
    pass
else:

    @flow
    def geoBoundariesOCHA_flow(config: geoBoundariesOCHAConfiguration):
        geoBoundariesOCHA(config).run(config.run)


if __name__ == "__main__":
    config = get_config(geoBoundariesOCHAConfiguration)
    geoBoundariesOCHA(config).run(config.run)
