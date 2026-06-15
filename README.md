# CMS Incremental ELT Pipeline

An incremental, idempotent ELT pipeline that ingests CMS hospital quality data
(mortality and complication measures, hospital ownership/type) into a local
DuckDB warehouse, transforms it into an analysis-ready mart, and monitors its
own data quality and freshness.

The dataset choice is deliberate: hospital ownership versus risk-adjusted
mortality is a question with real econometric content, so the pipeline feeds
analysis worth doing rather than being a throwaway demo.

## Why this exists

Pulling a public dataset once is trivial. The hard, valuable part is keeping a
warehouse current **reliably and unattended** as the source changes. This
project implements the properties that distinguish infrastructure from a script:

- **Incremental loading.** Each dataset has a stored *watermark* (the source's
  `modified` timestamp). A run first does a cheap metadata check and **skips the
  dataset entirely if nothing changed**, instead of re-downloading everything.
- **Idempotency.** Loads are `UPSERT`s keyed on a natural key, so re-running
  after a crash (or a forced full refresh) converges to exactly one clean copy
  of the data, never duplicates.
- **Observability.** Every run records status, row counts, and per-check results
  to a run-history table; `status` reports data freshness and recent runs.
- **Data-quality contracts.** After each transform, the mart is validated
  (non-empty, primary-key uniqueness, score range). A failed check **does not
  advance the watermark**, so the next run retries rather than locking in bad data.
- **Resilience.** The live HTTP extractor paginates the full result set and
  retries transient failures with exponential backoff and explicit timeouts.

## Architecture

```
source (CMS API or local mock)
        │   get_source_modified()  ── cheap metadata check
        ▼
   [ watermark gate ]  ── skip if source unchanged
        │
        ▼  extract()
   raw_<name>      landing zone (verbatim JSON)            ← Load
        │
        ▼  idempotent UPSERT on natural key
   stg_<name>      typed staging, one row per facility
        │
        ▼  SQL transform in-warehouse
   mart_<name>     analysis-ready (numeric score, ownership class)  ← Transform
        │
        ▼
   data-quality checks ──► run history + watermark advance
```

The **Extract → Load → Transform** order (load raw first, transform in SQL
inside the warehouse) is the modern ELT pattern: the untouched source is always
preserved, so transforms can be changed and replayed without re-fetching.

## Live vs. mock source

The extractor sits behind an interface with two implementations selected by one
flag, so the orchestrator is identical in both modes:

- `mock` (default): reads local fixtures that mimic the CMS response shape.
  Runs fully offline and is what the test suite exercises.
- `live`: hits the real CMS Provider Data Catalog (DKAN) API, using the
  **stable dataset id** (which does not change across refreshes) exactly as CMS
  recommends for automated scripts.

```bash
# offline (default)
python -m cms_elt.cli run

# against the real CMS API
CMS_SOURCE_MODE=live python -m cms_elt.cli run
```

> Note: the live API host (`data.cms.gov`) must be reachable from wherever you
> run it. The mock mode exists so the full pipeline is runnable and testable
> without network access.

## Usage

```bash
pip install -r requirements.txt
export PYTHONPATH=src

python -m cms_elt.cli run            # incremental run (skips unchanged datasets)
python -m cms_elt.cli run --force    # ignore watermark, reprocess everything
python -m cms_elt.cli status         # data freshness + recent run history

pytest                               # run the test suite
```

## What the tests prove

| Test | Guarantee |
|------|-----------|
| `test_first_run_loads` | cold start extracts, loads, transforms |
| `test_unchanged_source_is_skipped` | the incremental watermark gate works |
| `test_changed_source_reloads_without_duplicates` | a source refresh reloads and upserts in place |
| `test_force_rerun_is_idempotent` | repeated full reprocessing never grows the table |

## Layout

```
src/cms_elt/
  config.py              datasets, paths, source-mode flag
  state.py               watermarks + run history (in DuckDB)
  extract/
    base.py              extractor interface
    live.py              CMS HTTP extractor (pagination, retry, backoff)
    mock.py              offline extractor + factory
    mock_source.py       CMS-shaped fixture generator
  load/loader.py         raw landing + idempotent staging upsert
  transform/transform.py SQL transform to analysis-ready mart
  observability/quality.py  data-quality contracts
  orchestrator.py        watermark gate + ELT + run recording
  cli.py                 run / status commands
tests/test_pipeline.py
```

## Next steps

- Add slowly-changing-dimension history on ownership (capture *when* a hospital
  flips for-profit/non-profit rather than overwriting) to support time-series
  analysis directly.
- Swap the hand-rolled orchestrator for Dagster assets to get a lineage graph
  and scheduling UI; the stage boundaries here map cleanly onto assets.
- Promote the data-quality checks into typed contracts (e.g. per-column
  expectations) and emit metrics on freshness/volume over time.
