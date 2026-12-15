# Sentinel-5P air pollution, monthly and yearly (Terrascope L3)

Global monthly and yearly averages of atmospheric trace gases from the
Sentinel-5P TROPOMI instrument: VITO's Terrascope Level-3 composites
(version 2) of the ESA OFFL Level-2 products (GEO-48).

**Coverage:** Global, monthly from May 2018 and yearly from 2019 to the present.
**Source:** [Terrascope Sentinel-5P products](https://docs.terrascope.be/DataProducts/Sentinel-5P/ProductsOverview.html),
STAC at `https://stac.terrascope.be`. Copernicus Sentinel data,
[Sentinel Data Legal Notice](https://sentinels.copernicus.eu/documents/247904/690755/Sentinel_Data_Legal_Notice);
each product has a VITO DOI (in the ingest JSONs).

| product | collection | grid | unit | what it is |
|---|---|---|---|---|
| `no2_yearly` / `no2_monthly` | `terrascope-s5p-l3-no2-{ty,tm}-v2` | 0.02° (~2.2 km) | µmol/m² | tropospheric NO2 column |
| `co_yearly` / `co_monthly` | `terrascope-s5p-l3-co-{ty,tm}-v2` | 0.05° (~5.6 km) | ppbv | column-averaged CO mixing ratio |
| `so2_yearly` | `terrascope-s5p-l3-so2-ty-v2` | 0.125° (~14 km) | µmol/m² | SO2 column (COBRA) |
| `hcho_yearly` | `terrascope-s5p-l3-hcho-ty-v2` | 0.05° (~5.6 km) | µmol/m² | tropospheric formaldehyde column |
| `ch4_yearly` | `terrascope-s5p-l3-ch4-ty-v2` | 0.05° (~5.6 km) | ppbv | column-averaged methane (XCH4) |

`so2_monthly`, `hcho_monthly` and `ch4_monthly` can also be run but are off by
default and have no ingest JSON: at these grid sizes their monthly values are
noisy or sparse.

The flow lists each collection's items through STAC, downloads each item's
data COG to `<raw_dir>/<collection>/`, and writes it to
`<output_dir>/<product>/s5p_<gas>_<YYYY>.tif` (yearly) or
`s5p_<gas>_<YYYYMM>.tif` (monthly). The source files are int16 with a scale
and offset (e.g. CH4 = 1650 + 0.05 × value), so each is rewritten as a
float32 COG in physical units with NaN nodata. Nothing else changes: same grid,
no resampling. SO2 keeps its negative values (retrieval noise around zero).

## Config

| field | description |
|---|---|
| `terrascope_username_block` / `terrascope_password_block` | names of the Prefect Secret blocks holding the Terrascope account (default `terrascope-username` / `terrascope-password`) |
| `raw_dir` / `output_dir` | where downloads and converted rasters go |
| `products` | comma-separated products to run (see table) |
| `overwrite_download` / `overwrite_processing` | redo existing files |

Downloads need a free [Terrascope](https://terrascope.be) account (see
[Setting up secrets](#setting-up-secrets)). The flow gets a fresh 5-minute
token (OIDC password grant, client `public`) for each file. Listing items
through STAC needs no login. Terrascope rate-limits downloads to 80 requests
per 10 s and 200 per 60 s per IP, so keep `max_workers` low.

## Setting up secrets

The flow logs in to Terrascope with a username and password. Under Prefect
they come from two Secret blocks, which are stored on the Prefect server (not
in git or the deployment's parameters). Create them once on each server
(staging and prod).

**1. Get a Terrascope account.** Register at https://terrascope.be. If you sign
in through EduGAIN, Google or another external login, also set a Terrascope
password at https://sso.terrascope.be/auth/realms/terrascope/account (Signing
in > Password): the flow can't use an external login.

**2. Point Prefect at the server.** From the repo root:

```bash
uv run prefect config view | grep PREFECT_API_URL
```

Switch with `uv run prefect profile use <profile>` if it's the wrong one.

**3. Save the username and password.** The password is read from a prompt, so it
doesn't end up in your shell history:

```bash
uv run python -c "from prefect.blocks.system import Secret; Secret(value='YOUR_USERNAME').save('terrascope-username', overwrite=True)"
uv run python -c "import getpass; from prefect.blocks.system import Secret; Secret(value=getpass.getpass('Terrascope password: ')).save('terrascope-password', overwrite=True)"
```

Or, in the Prefect UI: Blocks > + > Secret, once for each name. The names must
match `terrascope_username_block` / `terrascope_password_block` in
config.toml.

**4. Check them.** Both should be listed, and the login should return `200`
(`401` means a wrong username or password):

```bash
uv run prefect block ls | grep terrascope
uv run python -c "
import requests; from prefect.blocks.system import Secret
r = requests.post('https://sso.terrascope.be/auth/realms/terrascope/protocol/openid-connect/token',
    data={'grant_type': 'password', 'client_id': 'public',
          'username': Secret.load('terrascope-username').get(),
          'password': Secret.load('terrascope-password').get()})
print(r.status_code)"
```

To change the password later, rerun the second command in step 3.

**Local runs** (a non-Prefect backend) don't use the blocks. Put the account
in a gitignored `.env` in this directory instead:

```
terrascope_username=YOUR_USERNAME
terrascope_password=YOUR_PASSWORD
```

## Not used

Each item also has a `<GAS>_WEIGHT` raster (the observation weight behind each
composite cell), not downloaded. Also not used: Terrascope's daily products,
the European NO2 surface-concentration and CAMS-based NO2 products, and the
non-gas S5P products (aerosol index, O3, clouds), which Terrascope doesn't
offer as L3.

## Licence

Terrascope's data is free for research and education. The collections point to
the Copernicus Sentinel Data Legal Notice, and VITO defers to it: free use and
redistribution of derived products, with credit to Copernicus Sentinel data.
The ingest JSON citations give VITO's product DOI and that credit.
