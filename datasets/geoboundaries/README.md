# geoBoundaries

Administrative boundary data from the
[geoBoundaries](https://www.geoboundaries.org) project (William & Mary / AidData).

**Coverage:** Global, all admin levels  
**Source:** [geoBoundaries Open](https://github.com/wmgeolab/geoBoundaries)

## Config

| field | description |
|---|---|
| `gb_version` | geoBoundaries release ID (e.g. `gb80` = v8.0); pins the run to that release's immutable snapshot |
| `dl_iso3_list` | comma-separated ISO3 codes to download; empty = all countries |
| `output_dir` | destination directory; outputs land under `<output_dir>/<gb_version>/` |
| `skip_existing` | skip countries whose GPKG + metadata JSON already exist |

## Pipeline

1. **Resolve release** — looks up `gb_version` in `https://www.geoboundaries.org/api/releases` to get the
   release's version number (e.g. `8.0`) and immutable snapshot hash; fails with the list of available
   releases if the ID is unknown. Both appear in the output metadata (titles and `details`)
2. **Fetch index** — reads `https://www.geoboundaries.org/api/<gb_version>/gbOpen/ALL/ALL/`, a flat JSON list
   of boundaries for that release; download URLs point into the release snapshot
3. **Filter** — subsets to `dl_iso3_list` if non-empty; otherwise downloads all
4. **Name levels** — gives every country's levels a clean English name (see [Level names](#level-names));
   names geoBoundaries values it doesn't know yet, and overrides whose unit count changed, are logged as warnings
5. **Download + convert** — for each ISO3/admin-level entry: fetches the GeoJSON
   from geoboundaries.org, converts to GeoPackage, writes a raw metadata JSON alongside it

Output per item: `<gb_version>/<stem>.gpkg` + `<gb_version>/raw_<stem>.json` (+ `<stem>.json` GeoQuery ingest metadata)

## Level names

geoBoundaries' `boundaryCanonical` says what a country calls a level, but it is often blank, in a local
language, plural, or wrong (`wuleswali`, `Departamentos`, `People's Republic of China`). The GeoQuery metadata
adds a clean English name to `other`, next to geoBoundaries' own fields:

| key | example |
|---|---|
| `other.levelName` | `"District"` (AFG ADM2, canonical `wuleswali`); `null` when the level has no name |
| `other.levelNameSource` | `"geoBoundaries 8.0 boundaryCanonical"`, `"ADM0 is always Country"`, or the override's source URL |

The names come from [`level_names.py`](level_names.py) and three tables in `level_names_data/`:

| file | what it holds |
|---|---|
| `crosswalk.csv` | each `boundaryCanonical` value seen so far → a name, e.g. `wuleswali` → `District` |
| `overrides.csv` | names for one country and level where the canonical value is missing, wrong or vague, each with a source and the unit count it was checked against |
| `flags.csv` | levels whose data doesn't match the country's real hierarchy (e.g. DZA ADM2 is a copy of ADM1), each with a source |

Conventions: ADM0 is always `Country`; names are English, singular, Title Case, US spelling; a country's own
clear English term is kept (Tehsil, Hamlet, Economic Region) and only vague ones are replaced; country-specific
fixes go in `overrides.csv`, not `crosswalk.csv`; every override and flag has a checkable source, usually English
Wikipedia. Flags are only for major problems (a level that's missing or wrong), not out-of-date unit counts.

### Updating for a new release

Write the full lookup and check its warnings before running the flow:

```bash
python level_names.py https://www.geoboundaries.org/api/<gb_version>/gbOpen/ALL/ALL/ --version <x.y> -o lookup.csv
```

- **Values not in `crosswalk.csv`** are listed and the script exits with status 1: add them and run it again.
- **Overrides or flags whose unit count changed** may no longer fit that level: check them, then update `unit_count`.

The lookup CSV has one row per country and level, with the name, its `status` and `source`, the unit count,
and any `flag`. Tests: `uv run --with pytest pytest datasets/geoboundaries/tests`.

## Run

```bash
python main.py
```
