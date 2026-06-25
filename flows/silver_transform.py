"""
PawsFirst Veterinary Warehouse — Silver Staging Views

Creates cleaned, deduplicated staging views in the silver schema.

Usage:
    PYTHONPATH=. uv run python flows/silver_transform.py
"""

from __future__ import annotations

import time

from prefect import flow, get_run_logger, task

from flows.common import ensure_schemas, get_connection

STG_VET_CLINIC_SQL = """
CREATE OR REPLACE VIEW silver.stg_vet_clinic AS
SELECT
    clinic_id,
    clinic_name,
    city,
    state,
    area,
    CAST(opened_date AS DATE) AS opened_date,
    CAST(closed_date AS DATE) AS closed_date,
    COALESCE(is_current, TRUE) AS is_current,
    renamed_to,
    updated_at
FROM bronze.vet_clinic
"""

STG_VET_PATIENT_SQL = """
CREATE OR REPLACE VIEW silver.stg_vet_patient AS
WITH clinic_active AS (
    SELECT
        c1.clinic_id AS original_clinic_id,
        COALESCE(c2.clinic_id, c1.clinic_id) AS active_clinic_id
    FROM bronze.vet_clinic c1
    LEFT JOIN bronze.vet_clinic c2
        ON c1.renamed_to = c2.clinic_name
        AND c2.is_current = TRUE
)
SELECT
    p.patient_id,
    p.owner_id,
    p.patient_name,
    p.species,
    p.breed,
    CAST(p.date_of_birth AS DATE) AS date_of_birth,
    p.sex,
    p.weight_lbs,
    COALESCE(m.active_clinic_id, p.clinic_id) AS clinic_id,
    c.clinic_name,
    c.area AS clinic_area,
    p.insurance_provider,
    CAST(p.registration_date AS DATE) AS registration_date,
    COALESCE(p.is_active, TRUE) AS is_active,
    p.created_at,
    p.updated_at
FROM bronze.vet_patient p
LEFT JOIN clinic_active m
    ON p.clinic_id = m.original_clinic_id
LEFT JOIN bronze.vet_clinic c
    ON COALESCE(m.active_clinic_id, p.clinic_id) = c.clinic_id
    AND c.is_current = TRUE
"""

STG_VET_APPOINTMENT_SQL = """
CREATE OR REPLACE VIEW silver.stg_vet_appointment AS
WITH clinic_active AS (
    SELECT
        c1.clinic_id AS original_clinic_id,
        COALESCE(c2.clinic_id, c1.clinic_id) AS active_clinic_id
    FROM bronze.vet_clinic c1
    LEFT JOIN bronze.vet_clinic c2
        ON c1.renamed_to = c2.clinic_name
        AND c2.is_current = TRUE
),
deduped AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY appointment_id
            ORDER BY updated_at DESC NULLS LAST
        ) AS rn
    FROM bronze.vet_appointment
)
SELECT
    a.appointment_id,
    a.patient_id,
    a.provider_id,
    COALESCE(m.active_clinic_id, a.clinic_id) AS clinic_id,
    a.service_code,
    a.service_name,
    a.service_fee,
    CAST(a.appointment_date AS DATE) AS appointment_date,
    a.scheduled_at,
    a.status,
    CASE WHEN a.status = 'completed' THEN a.duration_minutes END AS duration_minutes,
    CASE WHEN a.status = 'completed' THEN TRUE ELSE FALSE END AS is_completed,
    CASE WHEN a.status = 'cancelled' THEN TRUE ELSE FALSE END AS is_cancelled,
    CASE WHEN a.status = 'no_show' THEN TRUE ELSE FALSE END AS is_no_show,
    a.created_at,
    a.updated_at
FROM deduped a
LEFT JOIN clinic_active m ON a.clinic_id = m.original_clinic_id
LEFT JOIN bronze.vet_clinic c ON COALESCE(m.active_clinic_id, a.clinic_id) = c.clinic_id AND c.is_current = TRUE
WHERE a.rn = 1
  AND (c.opened_date IS NULL OR a.appointment_date >= c.opened_date)
  AND (c.closed_date IS NULL OR a.appointment_date <= c.closed_date)
"""

STG_VET_REFERRAL_SQL = """
CREATE OR REPLACE VIEW silver.stg_vet_referral AS
WITH clinic_active AS (
    SELECT
        c1.clinic_id AS original_clinic_id,
        COALESCE(c2.clinic_id, c1.clinic_id) AS active_clinic_id
    FROM bronze.vet_clinic c1
    LEFT JOIN bronze.vet_clinic c2
        ON c1.renamed_to = c2.clinic_name
        AND c2.is_current = TRUE
),
valid_stages AS (
    SELECT
        *,
        CASE stage
            WHEN 'inquiry' THEN 0
            WHEN 'consultation' THEN 1
            WHEN 'registered' THEN 2
            WHEN 'active' THEN 3
            WHEN 'churned' THEN 4
        END AS stage_order
    FROM bronze.vet_referral
),
validated AS (
    SELECT
        r.referral_id,
        r.patient_id,
        COALESCE(m.active_clinic_id, r.clinic_id) AS clinic_id,
        r.referral_source,
        r.stage,
        r.stage_entered_at,
        r.stage_exited_at,
        r.stage_order,
        r.created_at,
        r.updated_at,
        LAG(r.stage_order) OVER (
            PARTITION BY r.referral_id
            ORDER BY r.stage_entered_at
        ) AS prev_stage_order,
        ROW_NUMBER() OVER (
            PARTITION BY r.referral_id, r.stage
            ORDER BY r.stage_entered_at DESC
        ) AS rn
    FROM valid_stages r
    LEFT JOIN clinic_active m ON r.clinic_id = m.original_clinic_id
)
SELECT
    referral_id,
    patient_id,
    clinic_id,
    referral_source,
    stage,
    stage_entered_at,
    stage_exited_at,
    CASE
        WHEN stage_exited_at IS NOT NULL AND stage_exited_at >= stage_entered_at
        THEN DATEDIFF('day', stage_entered_at, stage_exited_at)
        ELSE NULL
    END AS days_in_stage,
    created_at,
    updated_at
FROM validated
WHERE rn = 1
  AND (prev_stage_order IS NULL OR stage_order > prev_stage_order)
"""

STG_VET_OWNER_SQL = """
CREATE OR REPLACE VIEW silver.stg_vet_owner AS
SELECT
    owner_id,
    first_name,
    last_name,
    email,
    phone,
    city,
    state,
    created_at,
    updated_at
FROM bronze.vet_owner
"""

STG_VET_PROVIDER_SQL = """
CREATE OR REPLACE VIEW silver.stg_vet_provider AS
SELECT
    provider_id,
    first_name,
    last_name,
    full_name,
    credentials,
    specialty,
    clinic_id,
    CAST(hire_date AS DATE) AS hire_date,
    CAST(termination_date AS DATE) AS termination_date,
    COALESCE(is_active, TRUE) AS is_active,
    updated_at
FROM bronze.vet_provider
"""

STG_VET_INVOICE_SQL = """
CREATE OR REPLACE VIEW silver.stg_vet_invoice AS
WITH clinic_active AS (
    SELECT
        c1.clinic_id AS original_clinic_id,
        COALESCE(c2.clinic_id, c1.clinic_id) AS active_clinic_id
    FROM bronze.vet_clinic c1
    LEFT JOIN bronze.vet_clinic c2
        ON c1.renamed_to = c2.clinic_name
        AND c2.is_current = TRUE
)
SELECT
    i.invoice_id,
    i.appointment_id,
    i.patient_id,
    COALESCE(m.active_clinic_id, i.clinic_id) AS clinic_id,
    i.service_code,
    i.amount,
    i.payment_type,
    i.insurance_paid,
    i.patient_paid,
    CAST(i.invoice_date AS DATE) AS invoice_date,
    CAST(i.paid_date AS DATE) AS paid_date,
    i.status,
    i.created_at,
    i.updated_at
FROM bronze.vet_invoice i
LEFT JOIN clinic_active m ON i.clinic_id = m.original_clinic_id
"""


@task(
    name="Create silver views",
    retries=1,
    retry_delay_seconds=5,
    tags=["silver", "transform"],
)
def create_silver_views() -> dict:
    """Create all silver staging views."""
    logger = get_run_logger()
    con = get_connection()

    views = {
        "stg_vet_clinic": STG_VET_CLINIC_SQL,
        "stg_vet_patient": STG_VET_PATIENT_SQL,
        "stg_vet_appointment": STG_VET_APPOINTMENT_SQL,
        "stg_vet_referral": STG_VET_REFERRAL_SQL,
        "stg_vet_owner": STG_VET_OWNER_SQL,
        "stg_vet_provider": STG_VET_PROVIDER_SQL,
        "stg_vet_invoice": STG_VET_INVOICE_SQL,
    }

    results = {}

    try:
        ensure_schemas(con)

        for view_name, sql in views.items():
            try:
                con.execute(sql)
                row_count = con.execute(
                    f"SELECT COUNT(*) FROM silver.{view_name}"
                ).fetchone()[0]
                logger.info(f"Created silver.{view_name} ({row_count:,} rows)")
                results[view_name] = {"status": "success", "rows": row_count}
            except Exception as e:
                logger.error(f"Failed to create silver.{view_name}: {e}")
                results[view_name] = {"status": "failed", "error": str(e)}
    finally:
        con.close()

    return results


@flow(
    name="pawsfirst-silver-transform",
    description="Create silver staging views from bronze data",
    retries=0,
    timeout_seconds=120,
)
def silver_transform() -> dict:
    """Create all silver staging views."""
    logger = get_run_logger()
    start_time = time.time()

    logger.info("Starting silver transform")
    results = create_silver_views()

    duration = time.time() - start_time
    failed = [k for k, v in results.items() if v.get("status") == "failed"]

    logger.info(f"Silver transform complete in {duration:.1f}s")
    if failed:
        logger.warning(f"Failed views: {failed}")

    return {
        "status": "success" if not failed else "partial_failure",
        "views": results,
        "duration_seconds": round(duration, 1),
    }


if __name__ == "__main__":
    result = silver_transform()
    print(f"\nResult: {result['status']}")
    for name, info in result["views"].items():
        status = info["status"]
        rows = info.get("rows", "N/A")
        print(f"  silver.{name}: {rows} rows ({status})")
