# PawsFirst Veterinary Warehouse — AI Development Guide

## Project Overview
DuckDB + Prefect + Soda data warehouse using medallion architecture (bronze → silver → gold).

## Critical Rules
1. **Read conventions before writing SQL** — `docs/conventions.md` defines naming, SCD2 patterns, date grammar
2. **All flows use `flows/common.py` helpers** — never hardcode DB paths
3. **Every gold table must have a Soda v4 contract** in `soda/contracts/gold/`
4. **One logical change per migration** — sequential numbering in `sql/migrations/`

## Commands
```bash
# Seed data
uv run python scripts/seed_data.py

# Bronze ingest
$env:PYTHONPATH="."; uv run python flows/ingest.py

# Silver transform
$env:PYTHONPATH="."; uv run python flows/silver_transform.py

# Gold transform
$env:PYTHONPATH="."; uv run python flows/gold_transform.py

# Soda scan
uv run soda scan -d pawsfirst -c soda/configuration.yml soda/contracts/gold/dim_core_clinic.yml

# Tests
uv run pytest

# Lint
uv run ruff check .
```

## Database
- Local DuckDB file: `data/pawsfirst.duckdb`
- Schemas: `bronze` (raw), `silver` (cleaned views), `gold` (Kimball star)
- Connection via `flows.common.get_connection()`

## Conventions
- Gold naming: `{type}_{domain}_{entity}_{qualifier}` (e.g., `dim_clin_patient`, `fact_clin_appointment`)
- SCD2: UUID surrogate keys, `effective_start`/`effective_end`/`is_current`/`row_hash`
- Load pattern: DELETE + INSERT (no MERGE)
- Date grammar: `{event}_{provenance}_{type_suffix}` (e.g., `appointment_scheduled_at`)
- Column suffixes: `_sk` (surrogate), `_id` (natural), `_at` (timestamp), `_date` (date), `is_`/`has_` (boolean)

## Guardrails
- Never modify bronze tables directly — they are source-of-truth
- Silver objects should be VIEWs unless performance requires materialization
- Gold fact tables must link to SCD2 dimensions using type-2 point-in-time joins
- Always handle NULLs defensively (COALESCE, CASE)
- Soda contracts must have schema check + at least one business rule per table
