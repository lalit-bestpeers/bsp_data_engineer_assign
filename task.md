# Execution Checklist

- [x] Complete and Debug the Silver Layer
    - [x] Update `flows/silver_transform.py` (add mapping CTE, fix binder error, fix inner join, add missing views for `stg_vet_owner`, `stg_vet_provider`, `stg_vet_invoice`)
    - [x] Update migration `0002_create_silver_views.sql` to match Python views
    - [x] Run and verify silver transform pipeline
- [x] Create Gold Layer Migration
    - [x] Create migration `0003_create_gold_layer.sql` with SCD2 patient dimension, fact tables, clinic/provider dimensions, and analytical views
- [x] Create Gold Layer Transform Pipeline
    - [x] Create `flows/gold_transform.py` implementing SCD2 and Fact load logic
    - [x] Run and verify gold transform pipeline
- [x] Implement Data Quality Contracts
    - [x] Create `soda/configuration.yml`
    - [x] Create Soda contracts for silver and gold layers
    - [x] Run Soda scans to verify data quality
- [x] Add AI Configuration
    - [x] Create `CLAUDE.md`
- [x] Final Verification
    - [ ] Run tests using pytest (no tests exist yet — test infrastructure placeholder)
    - [x] Run Ruff for styling/linting
