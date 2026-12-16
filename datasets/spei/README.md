# SPEI drought index (SPEIbase)

Monthly Standardised Precipitation-Evapotranspiration Index from
[SPEIbase](https://spei.csic.es/database.html) (CSIC), global at 0.5 degrees, for
the 3-month and 12-month timescales. One COG per month and timescale.

SPEI is a z-score: below -1 is moderate drought, below -1.5 severe, below -2 extreme;
positive values are wetter than normal.

## Outputs
- `<output_dir>/v2_11/spei03/spei03_YYYYMM.tif` and `spei12/...`: 1981 onward (ingested by GeoQuery)
- `<output_dir>/v2_11/spei03_1901_1980/...` and `spei12_1901_1980/...`: 1901-1980, kept on
  disk outside the ingest path. Move them into the ingested folder to add them later.

COGs are float32, NaN nodata (oceans and failed fits), no overviews.

## Notes
- **Known issue:** SPEIbase v2.6-v2.12 misapply the PET unit conversion (biggest effect in arid
  regions). When the corrected release is published, set `version` and re-run.
- Source files are about 382 MB per timescale; kept by default (`keep_raw = true`).

## Tests

    cd datasets/spei && uv run --with pytest python -m pytest tests -q
