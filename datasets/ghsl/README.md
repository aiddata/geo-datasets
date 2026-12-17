# GHSL: settlement model, population and built-up surface (R2023A)

JRC [Global Human Settlement Layer](https://human-settlement.emergency.copernicus.eu/datasets.php)
R2023A products at 30 arc-seconds (about 1 km, WGS84), one COG per epoch. Epochs are 1975 to 2030
every 5 years; 2025 and 2030 are JRC projections.

One product per run, set with `product` in `config.toml`:

| `product` | Source | Values | Ingest JSON |
|---|---|---|---|
| `smod` | GHS-SMOD R2023A V2.0 | Degree of Urbanisation class (int16, nodata -200) | `ghsl_smod_r2023a_ingest.json` (categorical) |
| `pop` | GHS-POP R2023A V1.0 | people per cell (float32) | `ghsl_pop_r2023a_group_ingest.json`, member All (sum) |
| `built_s` | GHS-BUILT-S R2023A V1.0 | built-up surface, m² per cell (uint32) | `ghsl_built_s_r2023a_ingest.json` (sum) |
| `pop_by_smod` | derived from `smod` + `pop` | people per cell in urban centres, urban clusters, rural | `ghsl_pop_r2023a_group_ingest.json`, three members (sum) |

`pop_by_smod` downloads nothing: run `smod` and `pop` for the same epochs first. It gives population
by urbanisation class, which GeoQuery users can't derive from per-boundary outputs.

Population is one GeoQuery dataset group, `ghsl_population_r2023a`, with a "Settlement type"
dimension: All (`ghsl_pop_r2023a`, the `pop` product), Urban centre, Urban cluster and Rural (the
three `pop_by_smod` folders). Run `pop` and `pop_by_smod` for the same epochs before ingesting it.

`years` limits a run to some epochs (comma-separated); empty means all twelve.

## Outputs

    <output_dir>/r2023a/smod/ghsl_smod_r2023a_<year>.tif
    <output_dir>/r2023a/pop/ghsl_pop_r2023a_<year>.tif
    <output_dir>/r2023a/built_s/ghsl_built_s_r2023a_<year>.tif
    <output_dir>/r2023a/pop_by_smod/{urban_centre,urban_cluster,rural}/ghsl_pop_<group>_r2023a_<year>.tif

Raw zips go in `<raw_dir>/r2023a/<product>/` and are kept unless `keep_raw = false`.

## SMOD classes

| Code | Class | Domain |
|---|---|---|
| 30 | urban centre | urban |
| 23 | dense urban cluster | urban |
| 22 | semi-dense urban cluster | urban |
| 21 | suburban or peri-urban | urban |
| 13 | rural cluster | rural |
| 12 | low density rural | rural |
| 11 | very low density rural | rural |
| 10 | water | rural |
| -200 | no data | |

About 10,000 cells in the source hold an undocumented 0; the flow writes them as -200.
`pop_by_smod` groups: urban_centre = 30, urban_cluster = 21-23, rural = 10-13.

## Checks

- Every input must be EPSG:4326 at 1/120° with the expected size (43202 x 21384 for SMOD and POP,
  43201 x 21384 for BUILT-S, whose origin is offset by about 0.007°).
- `pop` and `built_s` global sums must be within `total_tolerance` (default 0.1%) of JRC's published
  totals (GHSL Data Package 2023, tables 20 and 13); turn off with `check_totals = false`.
- `pop_by_smod` groups must add up to the population total within 0.01%, and the SMOD and POP grids
  must match.

On the 2020 files: POP sums to 7,840,952,947 (exactly JRC's figure), BUILT-S to 464,579 km² (published
464,586 km²), and population splits 44.0% urban centres, 33.4% urban clusters, 22.6% rural.

## Notes

- The JRC server can be slow (about 0.4 MB/s seen); POP zips are about 480 MB per epoch. Finished
  zips aren't downloaded again unless `overwrite_download = true`.
- Licence CC BY 4.0 (`copyright.txt` beside the data). Cite the dataset DOIs in the ingest JSONs.

## Tests

    cd datasets/ghsl && uv run --with pytest python -m pytest tests -q
