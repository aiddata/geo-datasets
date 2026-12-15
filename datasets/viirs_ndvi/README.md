# VIIRS NDVI (NOAA-20, VJ113A3)

Monthly and yearly Normalized Difference Vegetation Index from NOAA-20 VIIRS
([VJ113A3 v002](https://doi.org/10.5067/VIIRS/VJ113A3.002)), as global COGs
in EPSG:4326 at 30 arc-seconds (about 1 km), January 2018 onward.

## Setup

1. Create a [NASA Earthdata login](https://urs.earthdata.nasa.gov/users/new) and generate a token.
2. Put `earthdata_token=<token>` in a gitignored `.env` in this directory.
3. Review `config.toml`: `years`, the directories, and `keep_raw`.

## What it does

For each month:
1. Finds the month's 284 HDF5 tiles in NASA's CMR catalog and downloads them to `<raw_dir>/vj113a3/YYYYMM/`.
2. Reads each tile's `1 km monthly NDVI` and `1 km monthly pixel reliability` layers.
   - It drops pixels ranked cloud shadow (7), snow/ice (8) or cloud (9), plus water and no data.
   - It keeps every other rank (0–6 Excellent to Poor; 10 Estimated; 11 LTAVG).
   - Fill values and values outside the layer's valid range become nodata.
   - Values are scaled to physical NDVI.
3. Mosaics the tiles in the sinusoidal grid, warps them to lat/lon with average resampling, and writes `<output_dir>/vj113a3/monthly/viirs_ndvi_YYYYMM.tif`.

Each year with all 12 months gets `<output_dir>/vj113a3/yearly/viirs_ndvi_YYYY.tif`, the per-pixel mean of the valid monthly values.

All COGs are float32 with NaN nodata and no overviews.

Months with missing or failed tiles are skipped and retried on the next run; a yearly file needs all 12 months.

## Notes

- **Raw tiles** are kept by default (`keep_raw = true`), about 3.7 GB a month (about 400 GB for 2018–2026). Monthly COGs are about 0.8 GB each.
- **Separate from AVHRR.** The series starts in 2018 (NOAA-20) and isn't calibrated against the AVHRR NDVI record (`ltdr_ndvi`, 1981 onward, 0.05°). Don't join the two.
- **Satellite.** To switch to another VIIRS satellite (e.g. `VNP13A3`, Suomi NPP, from 2012), change `product`. Outputs go to a directory named after the product.

## Tests

    cd datasets/viirs_ndvi && uv run --with pytest python -m pytest tests -q
