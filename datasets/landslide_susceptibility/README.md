# Landslide susceptibility (NASA, 2017)

NASA's global landslide susceptibility map
([Stanley & Kirschbaum 2017](https://doi.org/10.1007/s11069-017-2757-y)), published
as a COG for GeoQuery. It's a static, heuristic model of slope, geology, fault zones,
road networks and forest loss, at 30 arc-seconds (about 1km), covering 60°S to 72°N.

| Value | Class |
|---|---|
| 0 | water |
| 1 | very low |
| 2 | low |
| 3 | moderate |
| 4 | high |
| 5 | very high |
| 127 | nodata |

## What it does
1. Downloads the GeoTIFF from NASA's GPM landslide page (no login).
2. Checks it's the expected file: int8, EPSG:4326, 30" grid, 43200 x 15841, values 0-5 and 127. Any difference stops the run.
3. Copies it to `<output_dir>/landslide_susceptibility_2017.tif`, a COG without overviews.

GeoQuery counts cells per class for each boundary (categorical measure).

## Tests

    cd datasets/landslide_susceptibility && uv run --with pytest python -m pytest tests -q
