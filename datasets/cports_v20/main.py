"""
Prepare AidData's CPORTS v2.0 (Chinese-Financed Ports Overseas and Related
Terminals) as a point dataset for GeoQuery's filter-and-aggregate processing.

https://www.aiddata.org/data/chinese-financed-ports-overseas-and-related-terminals-dataset-2-0

Downloads the release zip, reads the "CPORTS 2.0 Records" sheet (one row per
record and port; multi-port records have one row per port, each with its share
of the amount), makes a point per row from port_latitude/port_longitude, and
writes the columns GeoQuery filters and adds up to a GeoPackage layer
`cports_v20_dynamic` (the layer the cports_v20_dynamic_filter_and_agg processor
reads). Rows without coordinates can't be placed and are dropped.

Also refreshes filter_ingest.json's `other.filters` (year ranges, categories)
from the written data.
"""
import json
import zipfile
from pathlib import Path

import geopandas as gpd
import pandas as pd
import pyogrio
import requests
from pydantic import field_validator

from data_manager import BaseDatasetConfiguration, Dataset, get_config

FILTER_INGEST = Path(__file__).parent / "filter_ingest.json"

DOWNLOAD_URL = "https://docs.aiddata.org/ad4/datasets/AidData_CPORTS_Dataset_v2.0.zip"
XLSX_NAME = "AidData_CPORTS_Dataset_v2.0/AidData_CPORTS_Dataset_v2.0.xlsx"
SHEET = "CPORTS 2.0 Records"
LAYER = "cports_v20_dynamic"

# source column -> output column. The output names are what the ingest JSON's
# filters and outcomes refer to; "value" is the processor's outcome column.
COLUMNS = {
    "aid_data_record_id": "AidData Record ID",
    "Title": "Title",
    "port_name": "Port Name",
    "terminal_name": "Terminal Name",
    "Country_of_Activity": "Country of Activity",
    "Country_of_Activity_ISO3": "Country ISO3",
    "Commitment_Year": "Commitment Year",
    "Implementation_Start_Year": "Implementation Start Year",
    "Completion_Year": "Completion Year",
    "Status": "Project Status",
    "Flow_Type_Simplified": "Flow Type Simplified",
    "Flow_Class": "Flow Class",
    "Sector_Name": "Sector Name",
    "seaport_recommended_for_aggregates": "Recommended for Aggregates",
    "Infrastructure": "Infrastructure",
    "port_facility": "Port Facility",
    "port_equipment": "Port Equipment",
    "port_stake_acquisition": "Port Stake Acquisition",
    "chinese_entity_present": "Chinese Entity Present",
    "chinese_naval_activity": "Chinese Naval Activity",
    "seaport_amount_constant_usd_2025": "value",
}

YEARS = ["Commitment Year", "Implementation Start Year", "Completion Year"]
# Yes/blank (or Yes/No) flags, stored as the "True"/"False" text the ingest
# JSON's categorical filters list
FLAGS = [
    "Recommended for Aggregates", "Infrastructure", "Port Facility", "Port Equipment",
    "Port Stake Acquisition", "Chinese Entity Present", "Chinese Naval Activity",
]
CATEGORIES = ["Project Status", "Flow Type Simplified", "Flow Class", "Country of Activity", "Sector Name"]


class CportsV20Configuration(BaseDatasetConfiguration):
    raw_dir: str
    output_dir: str
    overwrite_download: bool = False
    overwrite_process: bool = False

    @field_validator("raw_dir", "output_dir")
    @classmethod
    def validate_path(cls, f: str) -> Path:
        return Path(f)


class CportsV20(Dataset):

    name = "CPORTS v2.0"

    def __init__(self, config: CportsV20Configuration):
        self.config = config
        self.raw_dir = config.raw_dir
        self.output_dir = config.output_dir
        self.overwrite_download = config.overwrite_download
        self.overwrite_process = config.overwrite_process

        self.download_path = self.raw_dir / "AidData_CPORTS_Dataset_v2.0.zip"
        self.xlsx_path = self.raw_dir / Path(XLSX_NAME).name
        self.output_path = self.output_dir / f"{LAYER}.gpkg"

    def download(self):
        logger = self.get_logger()

        if self.download_path.exists() and not self.overwrite_download:
            logger.info(f"Download exists, skipping: {self.download_path}")
            return

        logger.info(f"Downloading {DOWNLOAD_URL}")
        with self.tmp_to_dst_file(self.download_path, make_dst_dir=True, tmp_dir=self.raw_dir) as tmp:
            with requests.get(DOWNLOAD_URL, stream=True, timeout=120) as r:
                r.raise_for_status()
                with open(tmp, "wb") as f:
                    for chunk in r.iter_content(chunk_size=1024 * 1024):
                        f.write(chunk)
            if not zipfile.is_zipfile(tmp):
                raise ValueError(f"{DOWNLOAD_URL} did not return a zip file")
        logger.info(f"Downloaded {self.download_path}")

    def read_records(self) -> pd.DataFrame:
        # GDAL's XLSX driver reads it, so the image needs no Excel library;
        # GDAL can't open an xlsx inside a zip, so extract it first
        with zipfile.ZipFile(self.download_path) as z, open(self.xlsx_path, "wb") as f:
            f.write(z.read(XLSX_NAME))
        df = pyogrio.read_dataframe(self.xlsx_path, layer=SHEET)
        missing = set(COLUMNS) | {"port_latitude", "port_longitude"}
        missing -= set(df.columns)
        if missing:
            raise ValueError(f"{SHEET} is missing columns {sorted(missing)}")
        return df

    def to_points(self, df: pd.DataFrame) -> gpd.GeoDataFrame:
        logger = self.get_logger()

        # one latitude is written with a Unicode minus sign
        def coord(s):
            return pd.to_numeric(s.astype("string").str.replace("−", "-").str.strip(), errors="coerce")

        lat, lon = coord(df["port_latitude"]), coord(df["port_longitude"])
        bad = lat.notna() & lon.notna() & ((lat.abs() > 90) | (lon.abs() > 180))
        if bad.any():
            raise ValueError(f"{bad.sum()} rows have coordinates out of range")

        placed = lat.notna() & lon.notna()
        dropped = df[~placed]
        logger.info(
            f"{len(df)} rows; dropping {len(dropped)} without coordinates "
            f"(${dropped['seaport_amount_constant_usd_2025'].sum() / 1e9:.2f}bn, constant 2025 USD)"
        )

        out = df.loc[placed, list(COLUMNS)].rename(columns=COLUMNS)
        out["AidData Record ID"] = out["AidData Record ID"].astype("int64")
        for c in YEARS:
            out[c] = out[c].astype("Int64")
        for c in FLAGS:
            yes = out[c].astype("string").str.strip().str.lower() == "yes"
            out[c] = yes.fillna(False).map({True: "True", False: "False"})
        for c in CATEGORIES:
            out[c] = out[c].astype("string").str.strip()

        return gpd.GeoDataFrame(
            out, geometry=gpd.points_from_xy(lon[placed], lat[placed]), crs="EPSG:4326"
        )

    def process(self):
        logger = self.get_logger()

        if self.output_path.exists() and not self.overwrite_process:
            logger.info(f"Output exists, skipping: {self.output_path}")
            return gpd.read_file(self.output_path, layer=LAYER)

        gdf = self.to_points(self.read_records())
        logger.info(
            f"Writing {len(gdf)} points ({gdf['AidData Record ID'].nunique()} records, "
            f"{gdf['Port Name'].nunique()} ports) to {self.output_path}"
        )
        # GPKG wants its own suffix, so write beside the output and rename
        tmp = self.output_path.with_suffix(".tmp.gpkg")
        self.output_dir.mkdir(parents=True, exist_ok=True)
        tmp.unlink(missing_ok=True)
        gdf.to_file(tmp, layer=LAYER, driver="GPKG")
        tmp.replace(self.output_path)
        return gdf

    def update_filter_ingest(self, gdf: gpd.GeoDataFrame):
        """Refresh the year ranges and categories in filter_ingest.json from the data."""
        logger = self.get_logger()

        with open(FILTER_INGEST) as f:
            ingest = json.load(f)

        def keep_order(existing, values):
            """Values in the data, in the JSON's existing order, new ones last."""
            values = set(values)
            kept = [v for v in existing if v in values]
            return kept + sorted(values - set(kept))

        filters = ingest["other"]["filters"]
        for c in YEARS:
            filters[c] = {"type": "range", "min": int(gdf[c].min()), "max": int(gdf[c].max())}
        for c in FLAGS + CATEGORIES:
            existing = filters.get(c, {}).get("categories", [])
            filters[c] = {"type": "categorical", "categories": keep_order(existing, gdf[c].dropna().unique())}

        with open(FILTER_INGEST, "w") as f:
            json.dump(ingest, f, indent=4, ensure_ascii=False)
            f.write("\n")
        logger.info(f"Updated filters in {FILTER_INGEST}")

    def main(self):
        self.download()
        gdf = self.process()
        self.update_filter_ingest(gdf)


try:
    from prefect import flow
except ImportError:
    pass
else:

    @flow
    def cports_v20(config: CportsV20Configuration):
        CportsV20(config).run(config.run)


if __name__ == "__main__":
    config = get_config(CportsV20Configuration)
    CportsV20(config).run(config.run)
