# CPORTS v2.0: Chinese-financed ports overseas

AidData's Chinese-Financed Ports Overseas and Related Terminals (CPORTS)
Dataset, Version 2.0: Chinese state-directed loans and grants for
seaport-related projects, 2000-2025, as points for GeoQuery's
filter-and-aggregate processing.

**Source:** [AidData](https://www.aiddata.org/data/chinese-financed-ports-overseas-and-related-terminals-dataset-2-0),
`https://docs.aiddata.org/ad4/datasets/AidData_CPORTS_Dataset_v2.0.zip`
(spreadsheet, field definitions and TUFF 4.0 methodology).
**Citation:** Thome, L., Fedorochko, R., and Zhang, S. 2026. Chinese-Financed
Ports Overseas and Related Terminals (CPORTS) Dataset, Version 2.0, 2000-2025.

The flow downloads the zip, reads the `CPORTS 2.0 Records` sheet with GDAL's
XLSX driver (no Excel library needed), and writes
`<output_dir>/cports_v20_dynamic.gpkg`, layer `cports_v20_dynamic`: one point
per row at `port_latitude`/`port_longitude`. It then refreshes the year ranges
and categories in `filter_ingest.json` from the written data, keeping the
existing order of categories.

GeoQuery adds up `value` within each boundary with
`cports_v20_dynamic_filter_and_agg` (GeoQuery repo,
`backend/analytics/processors/cports_filter_agg.py`). That processor reads the
`cports_v20_dynamic` layer, treats each filter name as a column name, and sums
the `value` column.

## Rows and values

- **One row per record and port.** A record that supports several ports has a
  row per port, each with that port's share of the amount, so rows add up
  without double counting. Rows recommended for aggregates sum to $23.85bn,
  matching AidData's "nearly $24 billion" headline.
- **Rows without coordinates are dropped:** 45 of 385 (about $3.9bn), mostly
  records with port name "NA". The output has 340 points, covering 318
  records at 162 ports.
- **Coordinates are cleaned:** one latitude uses a Unicode minus sign
  ("−17.75617"), which the flow converts.

## Columns

| output column | source column | notes |
|---|---|---|
| `value` | `seaport_amount_constant_usd_2025` | commitment, constant 2025 USD; empty for 48 rows with no amount |
| `Commitment Year`, `Implementation Start Year`, `Completion Year` | `Commitment_Year`, ... | integers; the last two can be empty |
| `Project Status`, `Flow Type Simplified`, `Flow Class`, `Sector Name`, `Country of Activity` | `Status`, `Flow_Type_Simplified`, `Flow_Class`, `Sector_Name`, `Country_of_Activity` | text categories |
| `Recommended for Aggregates`, `Infrastructure`, `Port Facility`, `Port Equipment`, `Port Stake Acquisition`, `Chinese Entity Present`, `Chinese Naval Activity` | `seaport_recommended_for_aggregates`, `Infrastructure`, `port_facility`, ... | "True"/"False" text, which is what the ingest JSON's filters list; the source has Yes/No or yes/blank, with mixed case |
| `AidData Record ID`, `Title`, `Port Name`, `Terminal Name`, `Country ISO3` | `aid_data_record_id`, `Title`, ... | for reference |

## Config

| field | description |
|---|---|
| `raw_dir` / `output_dir` | where the zip and the GeoPackage go |
| `overwrite_download` / `overwrite_process` | redo existing files |

No authentication is needed.

## Licence

The download page and the README sheet don't state a licence. Check with
AidData before relying on one.
