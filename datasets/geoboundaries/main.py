import json
from pathlib import Path

import geopandas as gpd
import requests
from pydantic import field_validator
import shapely

from data_manager import BaseDatasetConfiguration, Dataset, get_config

import level_names


class geoBoundariesDownloadConfiguration(BaseDatasetConfiguration):
    gb_version: str
    output_dir: str
    skip_existing: bool
    rebuild_meta: bool
    # Comma-separated ISO3 codes (e.g. "AFG,GHA"); empty means download all.
    # Kept as a string rather than a list so the Prefect run form renders a text
    # input instead of the array widget, whose "add item" button submits the form.
    dl_iso3_list: str = ""
    ingest_dir: str = "/data/boundaries/geoboundaries"

    @field_validator("output_dir")
    @classmethod
    def validate_path(cls, f: str) -> Path:
        return Path(f)


class geoBoundariesDownloadDataset(Dataset):

    name = "geoBoundariesDownload"

    def __init__(self, config: geoBoundariesDownloadConfiguration):
        self.config = config
        self.gb_version = config.gb_version
        self.version_tag = f"v{config.gb_version.removeprefix('gb')}"  # gb80 -> v80
        self.release_version = None  # e.g. "8.0", set by resolve_release()
        self.snapshot = None  # immutable snapshot hash, set by resolve_release()
        self.output_path = config.output_dir / config.gb_version
        self.skip_existing = config.skip_existing
        self.rebuild_meta = config.rebuild_meta
        self.dl_iso3_list = [
            code.strip() for code in config.dl_iso3_list.split(",") if code.strip()
        ]
        self.releases_url = "https://www.geoboundaries.org/api/releases"
        self.api_url = f"https://www.geoboundaries.org/api/{config.gb_version}/gbOpen/ALL/ALL/"
        self.ingest_dir = Path(config.ingest_dir)
        self.level_names = None  # level_names.Result, set by name_levels()

    def resolve_release(self):
        """Look up the release's real version number and snapshot hash."""
        logger = self.get_logger()

        response = requests.get(self.releases_url)
        response.raise_for_status()
        releases = response.json()

        release = next((r for r in releases if r["id"] == self.gb_version), None)
        if release is None:
            available = ", ".join(r["id"] for r in releases)
            raise ValueError(
                f"Unknown geoBoundaries release '{self.gb_version}'. Available: {available}"
            )

        self.release_version = release["version"]
        self.snapshot = release["snapshotId"]
        logger.info(
            f"Resolved {self.gb_version} -> v{self.release_version}, snapshot {self.snapshot}"
        )

    def prepare(self):
        logger = self.get_logger()

        self.resolve_release()

        logger.info(f"Fetching geoBoundaries metadata from {self.api_url}")
        response = requests.get(self.api_url)
        response.raise_for_status()
        api_data = response.json()

        self.name_levels(api_data)

        if self.dl_iso3_list:
            dl_items = [i for i in api_data if i["boundaryISO"] in self.dl_iso3_list]
        else:
            dl_items = list(api_data)

        dl_items = sorted(dl_items, key=lambda d: d["boundaryISO"])
        logger.info(f"Found {len(dl_items)} items to download")

        return [(i,) for i in dl_items]

    def name_levels(self, api_data: list):
        """Name every country's levels from the full index (see level_names.py)."""
        logger = self.get_logger()

        self.level_names = level_names.build(
            api_data,
            level_names.load_tables(),
            label=f"geoBoundaries {self.release_version} boundaryCanonical",
        )
        named = sum(1 for r in self.level_names.rows.values() if r["name"])
        logger.info(f"Named {named} of {len(self.level_names.rows)} levels")

        # Neither stops the run: unmapped levels get no name until crosswalk.csv
        # is updated, and changed counts may mean an override no longer fits.
        if self.level_names.unmapped:
            listed = "; ".join(
                f"{canonical!r} ({', '.join(where)})"
                for canonical, where in sorted(self.level_names.unmapped.items())
            )
            logger.warning(
                f"{len(self.level_names.unmapped)} boundaryCanonical values are not in "
                f"level_names_data/crosswalk.csv, so those levels have no name: {listed}"
            )
        if self.level_names.recount:
            logger.warning(
                "Overrides or flags were checked against a different number of units; "
                "confirm they still apply: " + "; ".join(self.level_names.recount)
            )

    def dl_gb_item(self, item: dict):
        logger = self.get_logger()

        iso3 = item["boundaryISO"]
        fc_type = item["boundaryType"]
        fc_name = f"gB_{self.version_tag}_{iso3}_{fc_type}"

        logger.info(f"Processing: {fc_name}")

        dl_url = item["gjDownloadURL"]
        self.gpkg_name = f"{Path(dl_url).stem}.gpkg"
        gpkg_path = self.output_path / self.gpkg_name
        raw_meta_path = self.output_path / f"raw_{Path(dl_url).stem}.json"

        meta_only = False
        if gpkg_path.exists() and raw_meta_path.exists():
            if self.rebuild_meta:
                logger.info(f"Rebuilding metadata for {fc_name}")
                meta_only = True
            elif self.skip_existing:
                logger.warning(f"Skipping existing: {fc_name}")
                return
        else:
            logger.info(f"Downloading: {dl_url}")

        if meta_only:
            try:
                gdf = gpd.read_file(gpkg_path)
            except Exception as e:
                logger.error(f"Failed to read existing GPKG {gpkg_path}: {e}")
                return
        else:
            try:
                gdf = gpd.read_file(dl_url)
            except Exception:
                if requests.get(dl_url).status_code == 404:
                    logger.error(f"404: {dl_url}")
                    return
                else:
                    try:
                        raw_json = requests.get(dl_url).json()
                        gdf = gpd.GeoDataFrame.from_features(raw_json["features"])
                    except Exception as e:
                        logger.error(f"Failed to download {dl_url}: {e}")
                        return

            if "shapeName" not in gdf.columns:
                potential_name_field = f"{fc_type}_NAME"
                if potential_name_field in gdf.columns:
                    gdf["shapeName"] = gdf[potential_name_field]
                else:
                    gdf["shapeName"] = None

            gdf.to_file(gpkg_path, driver="GPKG")


        # Export raw metadata from gB
        with open(raw_meta_path, "w") as file:
            json.dump(item, file, indent=4)

        adm_meta = self.build_metadata(item, fc_name)

        # Calculate spatial extent
        logger.debug(f"Calculating bounding box for {fc_name}")
        spatial_extent_wkt = shapely.box(*gdf.total_bounds).wkt
        adm_meta["spatial_extent"] = spatial_extent_wkt

        # Export processed metadata for GeoQuery ingest
        export_meta = {k: v for k, v in adm_meta.items() if k != "features"}
        export_meta["spatial_extent"] = spatial_extent_wkt
        json_path = gpkg_path.with_suffix(".json")
        with open(json_path, "w") as file:
            json.dump(export_meta, file, indent=4)

        logger.info(f"Successfully downloaded {fc_name}")


    def build_metadata(self, item: dict, fc_name: str) -> dict:
        """Build metadata dictionary for a geoBoundaries item."""
        iso3 = item["boundaryISO"]
        fc_type = item["boundaryType"]

        # geoBoundaries' own fields, plus a clean English name for the level
        # (e.g. "District" where boundaryCanonical is "wuleswali") and its source
        other = item.copy()
        level = self.level_names.rows.get((iso3, fc_type)) if self.level_names else None
        other["levelName"] = (level["name"] or None) if level else None
        other["levelNameSource"] = (level["source"] or None) if level else None

        return {
            "active": False,
            "public": True,
            "name": fc_name,
            "path": str(self.ingest_dir / self.gb_version / self.gpkg_name), # strip out everything before /data/boundaries
            "file_extension": ".gpkg",
            "title": f"geoBoundaries v{self.release_version} - {item['boundaryName']} {fc_type}",
            "description": (
                f"This feature collection represents the {fc_type} level "
                f"boundaries for {item['boundaryName']} ({iso3}) from geoBoundaries v{self.release_version}."
            ),
            "details": f"Based on geoBoundaries snapshot {self.snapshot}",
            "tags": ["geoboundaries", "administrative", "boundary"],
            "citation": (
                "Runfola, D. et al. (2020) geoBoundaries: A global database of "
                "political administrative boundaries. PLoS ONE 15(4): e0231866. "
                "https://doi.org/10.1371/journal.pone.0231866"
            ),
            "source_name": "geoBoundaries",
            "source_url": "geoboundaries.org",
            "other": other,
            "ingest_src": "geoquery_automated",
            "is_global": False,
            # GeoQuery docs match ^gb_v\d+_<iso3>$ to group releases of a country on one page
            "group_name": f"gb_{self.version_tag}_{iso3.lower()}",
            "group_title": f"{item['boundaryName']} - GeoBoundaries v{self.release_version}",
            "group_class": "parent" if fc_type == "ADM0" else "child",
            "group_level": int(fc_type[3:]),
        }


    def main(self):
        logger = self.get_logger()

        self.output_path.mkdir(exist_ok=True, parents=True)

        ingest_items = self.prepare()

        logger.info("Running geoBoundaries download")
        dl_run = self.run_tasks(self.dl_gb_item, ingest_items)
        self.log_run(dl_run)


try:
    from prefect import flow
except ImportError:
    pass
else:

    @flow
    def geoBoundariesDownloadFlow(config: geoBoundariesDownloadConfiguration):
        geoBoundariesDownloadDataset(config).run(config.run)


if __name__ == "__main__":
    config = get_config(geoBoundariesDownloadConfiguration)
    geoBoundariesDownloadDataset(config).run(config.run)
