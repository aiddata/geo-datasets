"""
PRIO-GRID — global 0.5 x 0.5 degree grid cells as a GeoQuery boundary

https://grid.prio.org

PRIO-GRID's cells are a fixed formula rather than data to download: a global
0.5 degree grid of 720 columns x 360 rows (259,200 cells), numbered row by row
from the cell at the bottom-left corner (-180, -90), going east and then
north. The flow builds the cells, with PRIO-GRID's ids and fields, so any
PRIO-GRID data can be joined on `gid`:

    col  = 1..720 (west to east)
    row  = 1..360 (south to north)
    gid  = (row - 1) * 720 + col
    xcoord, ycoord = the cell's center

With `land_only` (the default), only PRIO-GRID's own land cells are kept:
the 64,818 cells with land in PRIO-GRID v2's `landarea` variable (land area
from CShapes), read from PRIO-GRID's API, with that area as `landarea` (km2).
"""
from pathlib import Path

import geopandas as gpd
import numpy as np
import requests
import shapely
from pydantic import field_validator

from data_manager import BaseDatasetConfiguration, Dataset, get_config

CELL_SIZE = 0.5
N_COLS = 720
N_ROWS = 360
# PRIO-GRID v2's static `landarea` variable: the land area of each land cell
LANDAREA_URL = "https://grid.prio.org/api/data/61"
N_LAND_CELLS = 64818


class PrioGridConfiguration(BaseDatasetConfiguration):
    output_dir: str
    overwrite: bool
    # Keep only PRIO-GRID's land cells; false keeps all 259,200 cells
    land_only: bool = True

    @field_validator("output_dir")
    @classmethod
    def validate_path(cls, f: str) -> Path:
        return Path(f)


class PrioGrid(Dataset):

    name = "PRIO-GRID"

    def __init__(self, config: PrioGridConfiguration):
        self.config = config
        self.output_dir = config.output_dir
        self.overwrite = config.overwrite
        self.land_only = config.land_only

        suffix = "_land" if self.land_only else ""
        self.output_path = self.output_dir / f"priogrid{suffix}.gpkg"

    def build_cells(self) -> gpd.GeoDataFrame:
        """Every PRIO-GRID cell, with PRIO-GRID's ids and center coordinates."""
        cols, rows = np.meshgrid(np.arange(1, N_COLS + 1), np.arange(1, N_ROWS + 1))
        cols = cols.ravel()
        rows = rows.ravel()

        xmin = -180 + (cols - 1) * CELL_SIZE
        ymin = -90 + (rows - 1) * CELL_SIZE

        return gpd.GeoDataFrame(
            {
                "gid": (rows - 1) * N_COLS + cols,
                "col": cols,
                "row": rows,
                "xcoord": xmin + CELL_SIZE / 2,
                "ycoord": ymin + CELL_SIZE / 2,
            },
            geometry=shapely.box(xmin, ymin, xmin + CELL_SIZE, ymin + CELL_SIZE),
            crs="EPSG:4326",
        )

    def keep_land(self, cells: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
        """PRIO-GRID's land cells, with their land area (km2) as `landarea`."""
        logger = self.get_logger()

        logger.info(f"Fetching PRIO-GRID land cells from {LANDAREA_URL}")
        response = requests.get(LANDAREA_URL, timeout=300)
        response.raise_for_status()
        land = {c["gid"]: c["value"] for c in response.json()["cells"]}
        if len(land) != N_LAND_CELLS:
            raise ValueError(
                f"PRIO-GRID's landarea has {len(land)} cells; expected {N_LAND_CELLS}"
            )

        kept = cells[cells["gid"].isin(land)].copy()
        kept["landarea"] = kept["gid"].map(land)
        logger.info(f"Kept {len(kept)} of {len(cells)} cells: PRIO-GRID's land cells")
        return kept

    def main(self):
        logger = self.get_logger()

        if self.output_path.exists() and not self.overwrite:
            logger.info(f"Output exists, skipping: {self.output_path}")
            return

        logger.info("Building PRIO-GRID cells")
        cells = self.build_cells()
        if self.land_only:
            cells = self.keep_land(cells)


        # Not tmp_to_dst_file: its temp file has no suffix and already exists,
        # which GPKG writing doesn't accept. A sibling temp file, renamed when
        # complete, keeps a half-written file from looking finished
        logger.info(f"Writing {len(cells)} cells to {self.output_path}")
        self.output_dir.mkdir(parents=True, exist_ok=True)
        tmp = self.output_path.with_suffix(".tmp.gpkg")
        tmp.unlink(missing_ok=True)
        cells.to_file(tmp, driver="GPKG", layer="priogrid")
        tmp.replace(self.output_path)
        logger.info(f"Wrote {self.output_path}")


try:
    from prefect import flow
except ImportError:
    pass
else:

    @flow
    def priogrid(config: PrioGridConfiguration):
        PrioGrid(config).run(config.run)


if __name__ == "__main__":
    config = get_config(PrioGridConfiguration)
    PrioGrid(config).run(config.run)
