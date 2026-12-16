# IBTrACS tropical cyclone tracks

Storm best tracks from [IBTrACS v04r01](https://www.ncei.noaa.gov/products/international-best-track-archive)
(NOAA NCEI) as a GeoPackage of **track segments** for GeoQuery's feature-dataset
processor `ibtracs_v04r01_dynamic_filter_and_agg`, which counts the storms (or sums
the storm hours) crossing each boundary.

## Output
`<output_dir>/ibtracs_v04r01_segments.gpkg`, table `ibtracs_segments`, EPSG:4326.
One row per consecutive pair of valid points of a storm; the start point's values apply:

| Column | Meaning |
|---|---|
| `sid`, `name`, `season` | IBTrACS storm id, name, season |
| `year`, `month` | Calendar year and month of the start point |
| `basin`, `nature` | Basin (NA, SA, EP, WP, NI, SI, SP) and storm type (TS, ET, DS, SS, NR, MX) |
| `wind_kt` | `usa_wind`, else `wmo_wind` (knots); empty if neither |
| `category` | Saffir-Simpson `usa_sshs`: -5 unknown, -4 post-tropical, -3 disturbance, -2 subtropical, -1 depression, 0 tropical storm, 1-5 hurricane category |
| `hours` | Hours to the next point |
| `max_category_storm` | The storm's lifetime maximum category |

Only `main` tracks (no spur or provisional tracks) and seasons from `start_season`
(1980). Longitudes are wrapped to [-180, 180) and segments crossing the antimeridian
are split in two.

## Notes
- The source is updated in place several times a week, so every run re-downloads it
  and replaces the GeoPackage (only after the new one passes its checks).
- The run fails if the segment count is outside `min_segments`-`max_segments`.
- Storms of the current season appear once the agencies finalise them. When a season
  is complete, add its year to `year.categories` in `filter_ingest.json` and re-ingest.

## Tests

    cd datasets/ibtracs && uv run --with pytest python -m pytest tests -q
