# UN OCHA boundaries (via geoBoundaries gbOCHA)

UN OCHA's Common Operational Datasets for administrative boundaries (COD-AB),
as republished and standardized by geoBoundaries' `gbOCHA` product (GEO-229).

**Coverage:** 227 countries, ADM0-ADM5 (743 layers as of December 2026)
**Source:** [geoBoundaries gbOCHA API](https://www.geoboundaries.org/api?product=gbOCHA), from
[HDX COD-AB](https://data.humdata.org)
**License:** CC BY-IGO 3.0 for every layer (per item, in `boundaryLicense`)

## How it differs from `geoboundaries/`

- gbOCHA has no numbered releases (`/api/gb80/gbOCHA/...` is a 404); the API
  serves only `current`. Download URLs point into an immutable snapshot, so the
  flow records the snapshot hash in each layer's `details`, and writes to
  `<output_dir>/<first 12 characters of the snapshot>/`.
- It downloads geoBoundaries' GeoPackages directly; no GeoJSON conversion.
- No level names yet: geoBoundaries' `boundaryCanonical` and the level-name
  crosswalk in `geoboundaries/` aren't applied here.
- Citation and source come per layer from OCHA's attribution
  (`attribution`, `boundarySource`, `boundarySourceURL`).

## Config

| field | description |
|---|---|
| `output_dir` | where the files go, under a folder per snapshot |
| `ingest_dir` | the same folder as GeoQuery sees it (`path` in the ingest JSONs) |
| `dl_iso3_list` | comma-separated ISO3 codes; empty = all countries |
| `skip_existing` | skip layers whose GPKG and ingest JSON already exist |

Output per layer: `<name>.gpkg`, `raw_<name>.json` (geoBoundaries' own
metadata) and `<name>.json` (GeoQuery ingest metadata).

## To decide before ingesting

- Group names are `gbocha_<iso3>`; GeoQuery's docs group geoBoundaries
  releases with `^gb_v\d+_<iso3>$`, so OCHA layers won't join those pages.
- Whether to add level names, as `geoboundaries/` does.
