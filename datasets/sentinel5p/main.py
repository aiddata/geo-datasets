"""
Sentinel-5P TROPOMI Level-3 monthly and yearly composites from Terrascope (VITO)

https://docs.terrascope.be/DataProducts/Sentinel-5P/ProductsOverview.html
STAC: https://stac.terrascope.be (collections terrascope-s5p-l3-<gas>-<tm|ty>-v2)

For each product in the config, lists the collection's items through STAC,
downloads each item's data COG (a Terrascope account is needed), and rewrites
it as a float32 COG in physical units: the source files are int16 with a scale
and offset (e.g. CH4 = 1650 + 0.05 * value) that zonal statistics would
otherwise ignore. Nodata becomes NaN.

Outputs: <output_dir>/<product>/s5p_<gas>_<YYYY>.tif (yearly) or
s5p_<gas>_<YYYYMM>.tif (monthly).
"""
import re
import tempfile
from pathlib import Path

import numpy as np
import rasterio
import requests
from pydantic import field_validator
from rasterio.shutil import copy as rio_copy
from rasterio.windows import Window

from data_manager import BaseDatasetConfiguration, Dataset, get_config

STAC_ITEMS = "https://stac.terrascope.be/collections/{collection}/items"
TOKEN_URL = "https://sso.terrascope.be/auth/realms/terrascope/protocol/openid-connect/token"

# rows read at a time when converting a raster (the NO2 grid is 18000 x 8960)
STRIP_ROWS = 1024

# product -> (gas, period); the collection is terrascope-s5p-l3-<gas>-<tm|ty>-v2
# and the data asset is named after the gas in upper case
PRODUCTS = {
    "no2_yearly": ("no2", "yearly"),
    "no2_monthly": ("no2", "monthly"),
    "co_yearly": ("co", "yearly"),
    "co_monthly": ("co", "monthly"),
    "so2_yearly": ("so2", "yearly"),
    "so2_monthly": ("so2", "monthly"),
    "hcho_yearly": ("hcho", "yearly"),
    "hcho_monthly": ("hcho", "monthly"),
    "ch4_yearly": ("ch4", "yearly"),
    "ch4_monthly": ("ch4", "monthly"),
}

# Gases reported as mixing ratios (ppbv), which can't be zero or negative:
# values <= 0 are set to nodata (CO uses 0 for cells without observations).
# The others are column densities, where zero and negative values are genuine
# (retrieval noise around zero) and are kept.
POSITIVE_ONLY = {"co", "ch4"}

# monthly items before this are dropped: 2018-04 (CO only) is from Sentinel-5P
# commissioning and covers only ~17% of the globe
FIRST_MONTH = "201805"

# item ids look like S5P_OFFL_L3_NO2_TM_20180501_V200
ITEM_DATE = re.compile(r"_(\d{4})(\d{2})\d{2}_V\d+$")


def collection_for(product: str) -> str:
    gas, period = PRODUCTS[product]
    return f"terrascope-s5p-l3-{gas}-{'ty' if period == 'yearly' else 'tm'}-v2"


class Sentinel5PConfiguration(BaseDatasetConfiguration):
    raw_dir: str
    output_dir: str
    # Names of the Prefect Secret blocks holding the Terrascope account (free
    # registration at terrascope.be). Local runs (non-Prefect backends) read
    # terrascope_username / terrascope_password from the environment or .env.
    terrascope_username_block: str = "terrascope-username"
    terrascope_password_block: str = "terrascope-password"
    # Comma-separated keys of PRODUCTS. String, not list, so the Prefect run
    # form renders a text input rather than the array widget.
    products: str = "no2_yearly,no2_monthly,co_yearly,co_monthly,so2_yearly,hcho_yearly,ch4_yearly"
    overwrite_download: bool = False
    overwrite_processing: bool = False

    @field_validator("raw_dir", "output_dir")
    @classmethod
    def validate_path(cls, f: str) -> Path:
        return Path(f)

    @field_validator("products")
    @classmethod
    def validate_products(cls, v: str) -> str:
        unknown = [p.strip() for p in v.split(",") if p.strip() not in PRODUCTS]
        if unknown:
            raise ValueError(f"Unknown products {unknown}; choose from {list(PRODUCTS)}")
        return v


class Sentinel5P(Dataset):

    name = "Sentinel-5P L3 (Terrascope)"

    def __init__(self, config: Sentinel5PConfiguration):
        self.config = config
        self.raw_dir = config.raw_dir
        self.output_dir = config.output_dir
        self.products = [p.strip() for p in config.products.split(",") if p.strip()]
        self.overwrite_download = config.overwrite_download
        self.overwrite_processing = config.overwrite_processing

    def load_credentials(self):
        """Terrascope username and password: from Prefect Secret blocks when
        running under Prefect, else from the environment."""
        if self.backend == "prefect":
            from prefect.blocks.system import Secret

            self.username = Secret.load(self.config.terrascope_username_block).get()
            self.password = Secret.load(self.config.terrascope_password_block).get()
        else:
            import os

            import dotenv

            dotenv.load_dotenv()
            self.username = os.environ.get("terrascope_username")
            self.password = os.environ.get("terrascope_password")
        if not self.username or not self.password:
            raise RuntimeError("No Terrascope username/password found")

    def token(self) -> str:
        """A fresh access token. Tokens last 5 minutes, so each download gets
        its own rather than sharing one across tasks."""
        r = requests.post(
            TOKEN_URL,
            data={
                "grant_type": "password",
                "client_id": "public",
                "username": self.username,
                "password": self.password,
            },
            timeout=60,
        )
        if r.status_code in (400, 401):
            raise RuntimeError("Terrascope login failed: check the username and password")
        r.raise_for_status()
        return r.json()["access_token"]

    def list_items(self, product: str) -> list:
        """(period label, href, scale, offset, nodata) for every item of a
        product's collection, from STAC (no login needed)."""
        gas, period = PRODUCTS[product]
        asset = gas.upper()
        collection = collection_for(product)

        meta = requests.get(
            f"https://stac.terrascope.be/collections/{collection}", timeout=60
        ).json()["item_assets"][asset]
        scale = meta.get("raster:scale", 1.0)
        offset = meta.get("raster:offset", 0.0)
        nodata = meta.get("nodata")

        items = []
        url = STAC_ITEMS.format(collection=collection) + "?limit=200"
        while url:
            page = requests.get(url, timeout=60)
            page.raise_for_status()
            page = page.json()
            for f in page["features"]:
                m = ITEM_DATE.search(f["id"])
                if not m:
                    raise ValueError(f"Unexpected item id {f['id']} in {collection}")
                label = m.group(1) if period == "yearly" else m.group(1) + m.group(2)
                if period == "monthly" and label < FIRST_MONTH:
                    continue
                items.append((label, f["assets"][asset]["href"], scale, offset, nodata))
            url = next((l["href"] for l in page["links"] if l["rel"] == "next"), None)

        labels = [i[0] for i in items]
        if len(labels) != len(set(labels)):
            raise ValueError(f"{collection} has more than one item for a period: {sorted(labels)}")
        return sorted(items)

    def raw_path(self, product: str, href: str) -> Path:
        return self.raw_dir / collection_for(product) / href.rsplit("/", 1)[-1]

    def output_path(self, product: str, label: str) -> Path:
        gas, _ = PRODUCTS[product]
        return self.output_dir / product / f"s5p_{gas}_{label}.tif"

    def download(self, product: str, href: str):
        logger = self.get_logger()

        path = self.raw_path(product, href)
        if path.exists() and not self.overwrite_download:
            logger.info(f"Download exists, skipping: {path}")
            return

        with self.tmp_to_dst_file(path, make_dst_dir=True, tmp_dir=self.raw_dir) as tmp:
            headers = {"Authorization": f"Bearer {self.token()}"}
            with requests.get(href, headers=headers, stream=True, timeout=300) as r:
                r.raise_for_status()
                expected = int(r.headers.get("Content-Length", 0))
                written = 0
                with open(tmp, "wb") as f:
                    for chunk in r.iter_content(chunk_size=1024 * 1024 * 8):
                        f.write(chunk)
                        written += len(chunk)
            if expected and written != expected:
                raise IOError(f"Incomplete download of {href}: {written} of {expected} bytes")
        logger.info(f"Downloaded {path}")

    def convert(self, product: str, label: str, href: str, scale: float, offset: float, nodata):
        """Write one source raster as a float32 COG in physical units, NaN nodata."""
        logger = self.get_logger()

        out = self.output_path(product, label)
        if out.exists() and not self.overwrite_processing:
            logger.info(f"Exists, skipping: {out}")
            return

        src_path = self.raw_path(product, href)
        # convert in strips to a tiled GeoTIFF, then copy that to a COG (the
        # COG driver can't be written in pieces)
        with tempfile.TemporaryDirectory(dir=self.raw_dir) as work:
            staged = Path(work) / "converted.tif"
            with rasterio.open(src_path) as src:
                src_nodata = src.nodata if src.nodata is not None else nodata
                meta = src.meta.copy()
                meta.update(
                    count=1, dtype="float32", nodata=np.nan, driver="GTiff",
                    tiled=True, blockxsize=512, blockysize=512, compress="LZW",
                )
                with rasterio.open(staged, "w", **meta) as dst:
                    for row in range(0, src.height, STRIP_ROWS):
                        window = Window(0, row, src.width, min(STRIP_ROWS, src.height - row))
                        raw = src.read(1, window=window)
                        data = raw.astype("float32") * scale + offset
                        if src_nodata is not None:
                            data[raw == src_nodata] = np.nan
                        if PRODUCTS[product][0] in POSITIVE_ONLY:
                            data[data <= 0] = np.nan
                        dst.write(data, 1, window=window)

            with self.tmp_to_dst_file(out, make_dst_dir=True, validate_cog=True) as tmp:
                # no overviews: GeoQuery reads full resolution only
                rio_copy(
                    staged, tmp, driver="COG", compress="LZW", predictor=3,
                    OVERVIEWS="NONE",
                )
        logger.info(f"Wrote {out}")

    def main(self):
        logger = self.get_logger()

        self.load_credentials()

        items = {}
        for product in self.products:
            items[product] = self.list_items(product)
            labels = [i[0] for i in items[product]]
            logger.info(f"{product}: {len(labels)} items, {labels[0]} to {labels[-1]}")

        logger.info("Downloading")
        dl_run = self.run_tasks(
            self.download, [(p, href) for p, its in items.items() for _, href, *_ in its]
        )
        self.log_run(dl_run)

        logger.info("Converting to float COGs")
        conv_run = self.run_tasks(
            self.convert, [(p, *item) for p, its in items.items() for item in its]
        )
        self.log_run(conv_run)


try:
    from prefect import flow
except ImportError:
    pass
else:

    @flow
    def sentinel5p(config: Sentinel5PConfiguration):
        Sentinel5P(config).run(config.run)


if __name__ == "__main__":
    config = get_config(Sentinel5PConfiguration)
    Sentinel5P(config).run(config.run)
