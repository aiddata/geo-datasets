# PRIO-GRID

PRIO-GRID's global grid of 0.5 x 0.5 degree cells as a GeoQuery boundary
(GEO-214), so any data can be summarised to PRIO-GRID cells and joined to
PRIO-GRID data on `gid`.

**Coverage:** Global land: PRIO-GRID's 64,818 land cells (or all 259,200 cells)
**Source:** [PRIO-GRID](https://grid.prio.org)

PRIO-GRID's cells are a fixed formula rather than data to download, so the flow
builds them itself:

| field | meaning |
|---|---|
| `gid` | PRIO-GRID cell id: `(row - 1) * 720 + col`, from 1 at the bottom-left cell |
| `col` | 1-720, west to east from -180 |
| `row` | 1-360, south to north from -90 |
| `xcoord`, `ycoord` | the cell's center |
| `landarea` | land area of the cell in km2 (land cells only) |

The cells match PRIO-GRID's own cell file
([priogrid_cellshp.zip](https://grid.prio.org/extensions/priogrid_cellshp.zip),
all 259,200 cells) exactly: same ids, centers, columns and rows.

Land cells are PRIO-GRID's own: the 64,818 cells with a value in PRIO-GRID
v2's static `landarea` variable (land area from CShapes 0.4-2), read from
`https://grid.prio.org/api/data/61`. The flow stops if that count changes.

## Config

| field | description |
|---|---|
| `output_dir` | where `priogrid.gpkg` (or `priogrid_land.gpkg`) is written |
| `overwrite` | rebuild the file if it exists |
| `land_only` | keep only PRIO-GRID's land cells (default); false keeps all 259,200 |

No authentication is needed.

## Citation

Tollefsen, A. F., Strand, H. & Buhaug, H. (2012). PRIO-GRID: A unified spatial
data structure. Journal of Peace Research, 49(2), 363-374.
https://doi.org/10.1177/0022343311431287
