# CMS hospital data pipeline

Load hospital quality measures and ownership records from the CMS Provider Data Catalog into DuckDB. The pipeline supports research on hospital ownership and mortality.

## Setup

Use Python 3.10 or later. From the repository root on macOS or Linux, run

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
export PYTHONPATH=src
python -m pytest -q
```

## Local run

```sh
export CMS_SOURCE_MODE=mock
python -m cms_elt.cli run
python -m cms_elt.cli status
python -m cms_elt.cli run
python -m cms_elt.cli run --force
```

The first run creates missing fixtures under `data/mock/` with 25 rows per dataset. The second skips unchanged datasets. Use `--force` to reload them. The CLI exits with status 1 if any dataset fails.

## CMS API

```sh
CMS_SOURCE_MODE=live python -m cms_elt.cli run
```

Live mode requires access to data.cms.gov. Both modes use `data/warehouse/cms.duckdb`. Use separate checkouts to keep fixture data and live ownership history apart. The source timestamp controls refreshes, so a change of mode alone does not guarantee a reload.

## Tables

| Dataset | CMS ID | Staging key |
| --- | --- | --- |
| Complications and deaths | ynj2-r877 | facility_id, measure_id |
| Hospital general information | xubh-q36u | facility_id |

The original fixture had one measure per hospital. An earlier load keyed by facility alone overwrote measures in the live data. The quality table now keeps each facility and measure pair. Duplicate or blank keys fail the refresh.

Each changed dataset is downloaded in full. The pipeline stores normalized records as JSON in `raw_*` and replaces the corresponding `stg_*` snapshot. The reported source count, raw count and staged count must agree.

- `mart_complications_deaths` includes only scores that cast to a number. Unavailable scores remain in staging. Negative scores fail validation. Some measures can exceed 100.
- `mart_hospital_general` has one row per facility. CMS supplies ownership as `hospital_ownership`, normalized to `ownership`.
- `stg_hospital_ownership_history` tracks changes by facility. Periods use the dataset modification date, which may differ from the actual transfer date. An open period has a null end date.

## Failed runs

Each dataset commits separately. A failed refresh rolls back its tables and watermark. Inspect `_pipeline_runs` for the failure message and `_pipeline_watermark` for the last successful load. Fix the source issue and rerun. Use `--force` if the source timestamp has not changed.

Tests use temporary warehouses and simulated HTTP responses. They do not require access to CMS.
