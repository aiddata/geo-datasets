# Kummu GDP per capita and total GDP (PPP), 1990-2024

Global gridded GDP per capita and total GDP at purchasing power parity, in
2021 international dollars, from Kummu, Kosonen & Masoumzadeh Sayyar (2025),
data version 4 (GEO-223). Replaces the 2018 Kummu GDP/HDI data in
`_archive/kummu_gdp_hdi`.

**Coverage:** Global. GDP per capita: yearly 1990-2024 at 5 arc-minutes (~9 km).
Total GDP: 1990, 1995, ..., 2020 and 2024 at 30 arc-seconds (~900 m).
**Source:** [Zenodo record 18429133](https://doi.org/10.5281/zenodo.18429133) (v4, CC BY 4.0)

| variable | Zenodo file | what it is |
|---|---|---|
| `gdp_per_capita` | `rast_adm2_gdp_perCapita_1990_2024.tif` | GDP per capita, downscaled from admin 2 units; 5 arc-minutes, yearly 1990-2024 |
| `gdp_total` | `rast_gdpTot_1990_2024_30arcsec.tif` (1.4 GB) | total GDP: admin 2 GDP per capita times gridded population; 30 arc-seconds, 1990, 1995, ..., 2020, 2024 (2024 uses 2025 population) |

Each is the finest resolution the record has for that variable. Each source
file is a multiband GeoTIFF with one band per year. The flow downloads both
(checking the MD5s Zenodo publishes) and writes each year as its own COG:
`<output_dir>/<variable>/kummu_<variable>_<year>.tif`. Bands are matched to
years by their descriptions when the file has them, else in ascending order
(the record lists the years but doesn't state the band order). The 30
arc-second bands are copied in strips, so a whole band is never in memory.

## Config

| field | description |
|---|---|
| `raw_dir` / `output_dir` | where downloads and yearly rasters go |
| `zenodo_record` | Zenodo record id; a new version has a new id |
| `md5_gdp_per_capita` / `md5_gdp_total` | MD5s from the record; empty skips the check |
| `overwrite_download` / `overwrite_processing` | redo existing files |

No authentication is needed.

## Not used

The record also has admin-level rasters and GeoPackages, uncertainty (CV, SD)
rasters, and total GDP at 5 and 30 arc-minutes (yearly), which the 30
arc-second file replaces here.

## To check on the first run

- The source nodata value (not stated on the record); the COGs keep the
  source's own.
- That the 30 arc-second file's bands are 1990, 1995, ..., 2020, 2024 in that
  order (check its band descriptions, or that values grow over time).
- The value ranges, to fill in the ingest JSONs' descriptions if needed.

## Citation

Kummu, M., Kosonen, M. & Masoumzadeh Sayyar, S. (2025). Downscaled gridded
global dataset for gross domestic product (GDP) per capita PPP over 1990-2022.
Scientific Data, 12, 178. https://doi.org/10.1038/s41597-025-04487-x
