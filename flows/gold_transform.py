"""
PawsFirst Veterinary Warehouse — Gold Transform Flow

Creates conformed dimensions, fact tables, references, and aggregates.
Usage:
    PYTHONPATH=. uv run python flows/gold_transform.py
"""

from __future__ import annotations

import time
from pathlib import Path

from prefect import flow, get_run_logger, task

from flows.common import ensure_schemas, get_connection, run_migration

MIGRATION_PATH = Path(__file__).parent.parent / "sql" / "migrations" / "0003_create_gold_layer.sql"


@task(
    name="Run gold migrations",
    retries=0,
    tags=["gold", "migration"],
)
def run_gold_migrations() -> None:
    """Execute gold DDL migrations."""
    logger = get_run_logger()
    con = get_connection()
    try:
        ensure_schemas(con)
        run_migration(con, str(MIGRATION_PATH))
        logger.info("Gold migrations applied successfully")
    finally:
        con.close()


@task(
    name="Load ref budget targets",
    retries=1,
    tags=["gold", "ref"],
)
def load_ref_budget_targets() -> int:
    """Load reference budget targets."""
    logger = get_run_logger()
    con = get_connection()
    try:
        con.execute("DELETE FROM gold.ref_core_budget_target")
        con.execute(
            """
            INSERT INTO gold.ref_core_budget_target
            SELECT
                clinic_id,
                clinic_name,
                year,
                month,
                target_revenue,
                target_appointments,
                target_new_patients
            FROM bronze.vet_budget_target
            """
        )
        row_count = con.execute("SELECT COUNT(*) FROM gold.ref_core_budget_target").fetchone()[0]
        logger.info(f"Loaded {row_count:,} rows into gold.ref_core_budget_target")
        return row_count
    finally:
        con.close()


@task(
    name="Load dim core clinic (SCD2)",
    retries=1,
    tags=["gold", "dimension"],
)
def load_dim_core_clinic() -> int:
    """Load and update dim_core_clinic using SCD2 pattern."""
    logger = get_run_logger()
    con = get_connection()
    try:
        # Create temp table of updates
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE staging_clinic_changes AS
            SELECT
                stg.clinic_id,
                stg.clinic_name,
                stg.city,
                stg.state,
                stg.area,
                stg.opened_date,
                stg.closed_date,
                MD5(CONCAT_WS('||', stg.clinic_name, stg.city, stg.state, stg.area, COALESCE(stg.opened_date::VARCHAR, ''), COALESCE(stg.closed_date::VARCHAR, ''))) AS row_hash
            FROM silver.stg_vet_clinic stg
            LEFT JOIN gold.dim_core_clinic dim
                ON stg.clinic_id = dim.clinic_id
                AND dim.is_current = TRUE
            WHERE dim.clinic_id IS NULL OR stg.updated_at > dim.effective_start;
            """
        )

        changes = con.execute("SELECT COUNT(*) FROM staging_clinic_changes").fetchone()[0]
        if changes > 0:
            # 1. Close out old versions
            con.execute(
                """
                UPDATE gold.dim_core_clinic
                SET effective_end = CURRENT_TIMESTAMP,
                    is_current = FALSE
                WHERE clinic_id IN (SELECT clinic_id FROM staging_clinic_changes)
                  AND is_current = TRUE
                """
            )

            # 2. Insert new versions
            con.execute(
                """
                INSERT INTO gold.dim_core_clinic (
                    clinic_sk, clinic_id, clinic_name, city, state, area, opened_date, closed_date, effective_start, effective_end, is_current, row_hash
                )
                SELECT
                    gen_random_uuid() AS clinic_sk,
                    clinic_id,
                    clinic_name,
                    city,
                    state,
                    area,
                    opened_date,
                    closed_date,
                    CURRENT_TIMESTAMP AS effective_start,
                    NULL AS effective_end,
                    TRUE AS is_current,
                    row_hash
                FROM staging_clinic_changes
                """
            )

        row_count = con.execute("SELECT COUNT(*) FROM gold.dim_core_clinic").fetchone()[0]
        logger.info(f"Clinic dimension loaded: {row_count:,} total records ({changes:,} updates/inserts)")
        return row_count
    finally:
        con.close()


@task(
    name="Load dim clin provider (SCD2)",
    retries=1,
    tags=["gold", "dimension"],
)
def load_dim_clin_provider() -> int:
    """Load and update dim_clin_provider using SCD2 pattern."""
    logger = get_run_logger()
    con = get_connection()
    try:
        # Create temp table of updates
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE staging_provider_changes AS
            SELECT
                stg.provider_id,
                stg.first_name,
                stg.last_name,
                stg.full_name,
                stg.credentials,
                stg.specialty,
                stg.clinic_id,
                stg.hire_date,
                stg.termination_date,
                MD5(CONCAT_WS('||', stg.first_name, stg.last_name, stg.full_name, stg.credentials, stg.specialty, stg.clinic_id::VARCHAR, COALESCE(stg.hire_date::VARCHAR, ''), COALESCE(stg.termination_date::VARCHAR, ''), stg.is_active::VARCHAR)) AS row_hash
            FROM silver.stg_vet_provider stg
            LEFT JOIN gold.dim_clin_provider dim
                ON stg.provider_id = dim.provider_id
                AND stg.clinic_id = dim.clinic_id
                AND dim.is_current = TRUE
            WHERE dim.provider_id IS NULL OR stg.updated_at > dim.effective_start;
            """
        )

        changes = con.execute("SELECT COUNT(*) FROM staging_provider_changes").fetchone()[0]
        if changes > 0:
            # 1. Close out old versions
            con.execute(
                """
                UPDATE gold.dim_clin_provider
                SET effective_end = CURRENT_TIMESTAMP,
                    is_current = FALSE
                WHERE (provider_id, clinic_id) IN (SELECT provider_id, clinic_id FROM staging_provider_changes)
                  AND is_current = TRUE
                """
            )

            # 2. Insert new versions
            con.execute(
                """
                INSERT INTO gold.dim_clin_provider (
                    provider_sk, provider_id, first_name, last_name, full_name, credentials, specialty, clinic_id, hire_date, termination_date, effective_start, effective_end, is_current, row_hash
                )
                SELECT
                    gen_random_uuid() AS provider_sk,
                    provider_id,
                    first_name,
                    last_name,
                    full_name,
                    credentials,
                    specialty,
                    clinic_id,
                    hire_date,
                    termination_date,
                    CURRENT_TIMESTAMP AS effective_start,
                    NULL AS effective_end,
                    TRUE AS is_current,
                    row_hash
                FROM staging_provider_changes
                """
            )

        row_count = con.execute("SELECT COUNT(*) FROM gold.dim_clin_provider").fetchone()[0]
        logger.info(f"Provider dimension loaded: {row_count:,} total records ({changes:,} updates/inserts)")
        return row_count
    finally:
        con.close()


@task(
    name="Load dim clin patient (SCD2)",
    retries=1,
    tags=["gold", "dimension"],
)
def load_dim_clin_patient() -> int:
    """Load and update dim_clin_patient using SCD2 pattern."""
    logger = get_run_logger()
    con = get_connection()
    try:
        # Create temp table of updates
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE staging_patient_changes AS
            SELECT
                stg.patient_id,
                stg.owner_id,
                stg.patient_name,
                stg.species,
                stg.breed,
                stg.date_of_birth,
                stg.sex,
                stg.weight_lbs,
                stg.clinic_id,
                stg.insurance_provider,
                stg.registration_date,
                MD5(CONCAT_WS('||', stg.patient_name, stg.species, COALESCE(stg.breed, ''), COALESCE(stg.date_of_birth::VARCHAR, ''), stg.sex, COALESCE(stg.weight_lbs::VARCHAR, ''), stg.clinic_id::VARCHAR, COALESCE(stg.insurance_provider, ''), COALESCE(stg.registration_date::VARCHAR, ''), stg.is_active::VARCHAR)) AS row_hash
            FROM silver.stg_vet_patient stg
            LEFT JOIN gold.dim_clin_patient dim
                ON stg.patient_id = dim.patient_id
                AND dim.is_current = TRUE
            WHERE dim.patient_id IS NULL OR stg.updated_at > dim.effective_start;
            """
        )

        changes = con.execute("SELECT COUNT(*) FROM staging_patient_changes").fetchone()[0]
        if changes > 0:
            # 1. Close out old versions
            con.execute(
                """
                UPDATE gold.dim_clin_patient
                SET effective_end = CURRENT_TIMESTAMP,
                    is_current = FALSE
                WHERE patient_id IN (SELECT patient_id FROM staging_patient_changes)
                  AND is_current = TRUE
                """
            )

            # 2. Insert new versions
            con.execute(
                """
                INSERT INTO gold.dim_clin_patient (
                    patient_sk, patient_id, owner_id, patient_name, species, breed, date_of_birth, sex, weight_lbs, clinic_id, insurance_provider, registration_date, effective_start, effective_end, is_current, row_hash
                )
                SELECT
                    gen_random_uuid() AS patient_sk,
                    patient_id,
                    owner_id,
                    patient_name,
                    species,
                    breed,
                    date_of_birth,
                    sex,
                    weight_lbs,
                    clinic_id,
                    insurance_provider,
                    registration_date,
                    CURRENT_TIMESTAMP AS effective_start,
                    NULL AS effective_end,
                    TRUE AS is_current,
                    row_hash
                FROM staging_patient_changes
                """
            )

        row_count = con.execute("SELECT COUNT(*) FROM gold.dim_clin_patient").fetchone()[0]
        logger.info(f"Patient dimension loaded: {row_count:,} total records ({changes:,} updates/inserts)")
        return row_count
    finally:
        con.close()


@task(
    name="Load fact clin appointment",
    retries=1,
    tags=["gold", "fact"],
)
def load_fact_clin_appointment() -> int:
    """Load fact_clin_appointment table linking to SCD2 dimensions."""
    logger = get_run_logger()
    con = get_connection()
    try:
        con.execute("DELETE FROM gold.fact_clin_appointment")
        con.execute(
            """
            INSERT INTO gold.fact_clin_appointment (
                appointment_id, patient_sk, provider_sk, clinic_sk, service_code, service_name, service_fee, appointment_date, scheduled_at, status, duration_minutes, is_completed, is_cancelled, is_no_show, created_at, updated_at
            )
            SELECT
                a.appointment_id,
                COALESCE(pat.patient_sk, (SELECT patient_sk FROM gold.dim_clin_patient WHERE patient_id = a.patient_id AND is_current = TRUE)) AS patient_sk,
                COALESCE(prov.provider_sk, (SELECT provider_sk FROM gold.dim_clin_provider WHERE provider_id = a.provider_id AND clinic_id = a.clinic_id AND is_current = TRUE)) AS provider_sk,
                COALESCE(clin.clinic_sk, (SELECT clinic_sk FROM gold.dim_core_clinic WHERE clinic_id = a.clinic_id AND is_current = TRUE)) AS clinic_sk,
                a.service_code,
                a.service_name,
                a.service_fee,
                a.appointment_date,
                a.scheduled_at,
                a.status,
                a.duration_minutes,
                a.is_completed,
                a.is_cancelled,
                a.is_no_show,
                a.created_at,
                a.updated_at
            FROM silver.stg_vet_appointment a
            LEFT JOIN gold.dim_clin_patient pat
                ON a.patient_id = pat.patient_id
                AND pat.effective_start <= a.created_at
                AND (pat.effective_end IS NULL OR pat.effective_end > a.created_at)
            LEFT JOIN gold.dim_clin_provider prov
                ON a.provider_id = prov.provider_id
                AND a.clinic_id = prov.clinic_id
                AND prov.effective_start <= a.created_at
                AND (prov.effective_end IS NULL OR prov.effective_end > a.created_at)
            LEFT JOIN gold.dim_core_clinic clin
                ON a.clinic_id = clin.clinic_id
                AND clin.effective_start <= a.created_at
                AND (clin.effective_end IS NULL OR clin.effective_end > a.created_at)
            """
        )
        row_count = con.execute("SELECT COUNT(*) FROM gold.fact_clin_appointment").fetchone()[0]
        logger.info(f"Loaded {row_count:,} rows into gold.fact_clin_appointment")
        return row_count
    finally:
        con.close()


@task(
    name="Load fact fin invoice",
    retries=1,
    tags=["gold", "fact"],
)
def load_fact_fin_invoice() -> int:
    """Load fact_fin_invoice table linking to SCD2 dimensions."""
    logger = get_run_logger()
    con = get_connection()
    try:
        con.execute("DELETE FROM gold.fact_fin_invoice")
        con.execute(
            """
            INSERT INTO gold.fact_fin_invoice (
                invoice_id, appointment_id, patient_sk, clinic_sk, service_code, amount, payment_type, insurance_paid, patient_paid, invoice_date, paid_date, status, created_at, updated_at
            )
            SELECT
                i.invoice_id,
                i.appointment_id,
                COALESCE(pat.patient_sk, (SELECT patient_sk FROM gold.dim_clin_patient WHERE patient_id = i.patient_id AND is_current = TRUE)) AS patient_sk,
                COALESCE(clin.clinic_sk, (SELECT clinic_sk FROM gold.dim_core_clinic WHERE clinic_id = i.clinic_id AND is_current = TRUE)) AS clinic_sk,
                i.service_code,
                i.amount,
                i.payment_type,
                i.insurance_paid,
                i.patient_paid,
                i.invoice_date,
                i.paid_date,
                i.status,
                i.created_at,
                i.updated_at
            FROM silver.stg_vet_invoice i
            LEFT JOIN gold.dim_clin_patient pat
                ON i.patient_id = pat.patient_id
                AND pat.effective_start <= i.created_at
                AND (pat.effective_end IS NULL OR pat.effective_end > i.created_at)
            LEFT JOIN gold.dim_core_clinic clin
                ON i.clinic_id = clin.clinic_id
                AND clin.effective_start <= i.created_at
                AND (clin.effective_end IS NULL OR clin.effective_end > i.created_at)
            """
        )
        row_count = con.execute("SELECT COUNT(*) FROM gold.fact_fin_invoice").fetchone()[0]
        logger.info(f"Loaded {row_count:,} rows into gold.fact_fin_invoice")
        return row_count
    finally:
        con.close()


@task(
    name="Load agg clinic weekly",
    retries=1,
    tags=["gold", "aggregate"],
)
def load_agg_clinic_weekly() -> int:
    """Load weekly clinic aggregate summary table."""
    logger = get_run_logger()
    con = get_connection()
    try:
        con.execute("DELETE FROM gold.agg_clin_clinic_weekly")
        con.execute(
            """
            INSERT INTO gold.agg_clin_clinic_weekly (
                clinic_id, clinic_name, city, state, area, week_start_date, total_appointments, completion_rate, cancellation_rate, no_show_rate
            )
            SELECT
                c.clinic_id,
                c.clinic_name,
                c.city,
                c.state,
                c.area,
                DATE_TRUNC('week', a.appointment_date)::DATE AS week_start_date,
                COUNT(*) AS total_appointments,
                SUM(CASE WHEN a.is_completed = TRUE THEN 1 ELSE 0 END)::DOUBLE / COUNT(*) AS completion_rate,
                SUM(CASE WHEN a.is_cancelled = TRUE THEN 1 ELSE 0 END)::DOUBLE / COUNT(*) AS cancellation_rate,
                SUM(CASE WHEN a.is_no_show = TRUE THEN 1 ELSE 0 END)::DOUBLE / COUNT(*) AS no_show_rate
            FROM gold.fact_clin_appointment a
            JOIN gold.dim_core_clinic c ON a.clinic_sk = c.clinic_sk
            GROUP BY 1, 2, 3, 4, 5, 6
            """
        )
        row_count = con.execute("SELECT COUNT(*) FROM gold.agg_clin_clinic_weekly").fetchone()[0]
        logger.info(f"Loaded {row_count:,} rows into gold.agg_clin_clinic_weekly")
        return row_count
    finally:
        con.close()


@flow(
    name="pawsfirst-gold-transform",
    description="Run migrations and populate conformed gold layer objects",
    retries=0,
    timeout_seconds=300,
)
def gold_transform() -> dict:
    """Populate gold layer schema."""
    logger = get_run_logger()
    start_time = time.time()

    logger.info("Starting gold layer migrations and transformation")
    run_gold_migrations()

    ref_rows = load_ref_budget_targets()
    clinics_rows = load_dim_core_clinic()
    providers_rows = load_dim_clin_provider()
    patients_rows = load_dim_clin_patient()
    appointments_rows = load_fact_clin_appointment()
    invoices_rows = load_fact_fin_invoice()
    weekly_rows = load_agg_clinic_weekly()

    duration = time.time() - start_time
    logger.info(f"Gold transform complete in {duration:.1f}s")

    return {
        "status": "success",
        "duration_seconds": round(duration, 1),
        "results": {
            "ref_budget_target": ref_rows,
            "dim_core_clinic": clinics_rows,
            "dim_clin_provider": providers_rows,
            "dim_clin_patient": patients_rows,
            "fact_clin_appointment": appointments_rows,
            "fact_fin_invoice": invoices_rows,
            "agg_clin_clinic_weekly": weekly_rows,
        },
    }


if __name__ == "__main__":
    result = gold_transform()
    print(f"\nResult: {result['status']}")
    for tbl, count in result["results"].items():
        print(f"  gold.{tbl}: {count} rows")
