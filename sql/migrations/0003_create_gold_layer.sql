-- Migration 0003: Create gold layer tables and views
-- Business-semantic layer following Kimball star schema conventions

CREATE SCHEMA IF NOT EXISTS gold;

-- PHASE_BREAK

-- Dimensions (SCD2)
CREATE TABLE IF NOT EXISTS gold.dim_core_clinic (
    clinic_sk           UUID PRIMARY KEY,
    clinic_id           INTEGER,
    clinic_name         VARCHAR,
    city                VARCHAR,
    state               VARCHAR,
    area                VARCHAR,
    opened_date         DATE,
    closed_date         DATE,
    effective_start     TIMESTAMP,
    effective_end       TIMESTAMP,
    is_current          BOOLEAN,
    row_hash            VARCHAR
);

CREATE TABLE IF NOT EXISTS gold.dim_clin_provider (
    provider_sk         UUID PRIMARY KEY,
    provider_id         INTEGER,
    first_name          VARCHAR,
    last_name           VARCHAR,
    full_name           VARCHAR,
    credentials         VARCHAR,
    specialty           VARCHAR,
    clinic_id           INTEGER,
    hire_date           DATE,
    termination_date    DATE,
    effective_start     TIMESTAMP,
    effective_end       TIMESTAMP,
    is_current          BOOLEAN,
    row_hash            VARCHAR
);

CREATE TABLE IF NOT EXISTS gold.dim_clin_patient (
    patient_sk          UUID PRIMARY KEY,
    patient_id          INTEGER,
    owner_id            INTEGER,
    patient_name        VARCHAR,
    species             VARCHAR,
    breed               VARCHAR,
    date_of_birth       DATE,
    sex                 VARCHAR,
    weight_lbs          DOUBLE,
    clinic_id           INTEGER,
    insurance_provider  VARCHAR,
    registration_date   DATE,
    effective_start     TIMESTAMP,
    effective_end       TIMESTAMP,
    is_current          BOOLEAN,
    row_hash            VARCHAR
);

-- Fact Tables
CREATE TABLE IF NOT EXISTS gold.fact_clin_appointment (
    appointment_id      INTEGER PRIMARY KEY,
    patient_sk          UUID,
    provider_sk         UUID,
    clinic_sk           UUID,
    service_code        VARCHAR,
    service_name        VARCHAR,
    service_fee         DOUBLE,
    appointment_date    DATE,
    scheduled_at        TIMESTAMP,
    status              VARCHAR,
    duration_minutes    INTEGER,
    is_completed        BOOLEAN,
    is_cancelled        BOOLEAN,
    is_no_show          BOOLEAN,
    created_at          TIMESTAMP,
    updated_at          TIMESTAMP
);

CREATE TABLE IF NOT EXISTS gold.fact_fin_invoice (
    invoice_id          INTEGER PRIMARY KEY,
    appointment_id      INTEGER,
    patient_sk          UUID,
    clinic_sk           UUID,
    service_code        VARCHAR,
    amount              DOUBLE,
    payment_type        VARCHAR,
    insurance_paid      DOUBLE,
    patient_paid        DOUBLE,
    invoice_date        DATE,
    paid_date           DATE,
    status              VARCHAR,
    created_at          TIMESTAMP,
    updated_at          TIMESTAMP
);

-- Reference Tables
CREATE TABLE IF NOT EXISTS gold.ref_core_budget_target (
    clinic_id               INTEGER,
    clinic_name             VARCHAR,
    year                    INTEGER,
    month                   INTEGER,
    target_revenue          DOUBLE,
    target_appointments     INTEGER,
    target_new_patients     INTEGER
);

-- Pre-aggregated Weekly Clinic Summary
CREATE TABLE IF NOT EXISTS gold.agg_clin_clinic_weekly (
    clinic_id               INTEGER,
    clinic_name             VARCHAR,
    city                    VARCHAR,
    state                   VARCHAR,
    area                    VARCHAR,
    week_start_date         DATE,
    total_appointments      INTEGER,
    completion_rate         DOUBLE,
    cancellation_rate       DOUBLE,
    no_show_rate            DOUBLE
);

-- PHASE_BREAK

-- Analytical View for Referral Funnel (Requirement 2)
CREATE OR REPLACE VIEW gold.v_pipe_funnel_summary AS
WITH stage_counts AS (
    SELECT
        DATE_TRUNC('month', stage_entered_at)::DATE AS funnel_month,
        clinic_id,
        referral_source,
        COUNT(CASE WHEN stage = 'inquiry' THEN 1 END) AS count_inquiries,
        COUNT(CASE WHEN stage = 'consultation' THEN 1 END) AS count_consultations,
        COUNT(CASE WHEN stage = 'registered' THEN 1 END) AS count_registrations,
        COUNT(CASE WHEN stage = 'active' THEN 1 END) AS count_active,
        MEDIAN(CASE WHEN stage = 'inquiry' THEN days_in_stage END) AS median_days_inquiry,
        MEDIAN(CASE WHEN stage = 'consultation' THEN days_in_stage END) AS median_days_consultation,
        MEDIAN(CASE WHEN stage = 'registered' THEN days_in_stage END) AS median_days_registered
    FROM silver.stg_vet_referral
    GROUP BY 1, 2, 3
)
SELECT
    funnel_month,
    clinic_id,
    referral_source,
    count_inquiries,
    count_consultations,
    count_registrations,
    count_active,
    -- Conversion rates between stages
    CASE WHEN count_inquiries > 0 THEN count_consultations::DOUBLE / count_inquiries ELSE 0.0 END AS inquiry_to_consultation_rate,
    CASE WHEN count_consultations > 0 THEN count_registrations::DOUBLE / count_consultations ELSE 0.0 END AS consultation_to_registration_rate,
    CASE WHEN count_registrations > 0 THEN count_active::DOUBLE / count_registrations ELSE 0.0 END AS registration_to_active_rate,
    -- Median days spent in each stage
    COALESCE(median_days_inquiry, 0.0) AS median_days_inquiry,
    COALESCE(median_days_consultation, 0.0) AS median_days_consultation,
    COALESCE(median_days_registered, 0.0) AS median_days_registered
FROM stage_counts;

-- PHASE_BREAK

-- Analytical View for Revenue vs Budget (Requirement 3)
CREATE OR REPLACE VIEW gold.v_fin_revenue_by_clinic_monthly AS
WITH actuals AS (
    SELECT
        clinic_id,
        EXTRACT(year FROM invoice_date) AS invoice_year,
        EXTRACT(month FROM invoice_date) AS invoice_month,
        SUM(amount) AS total_invoiced,
        SUM(CASE WHEN payment_type = 'insurance' THEN amount ELSE 0.0 END) AS insurance_invoiced,
        SUM(CASE WHEN payment_type = 'self_pay' THEN amount ELSE 0.0 END) AS self_pay_invoiced,
        SUM(insurance_paid) AS total_insurance_paid,
        SUM(patient_paid) AS total_patient_paid,
        SUM(insurance_paid + patient_paid) AS total_paid,
        COUNT(DISTINCT appointment_id) AS total_appointments
    FROM silver.stg_vet_invoice
    GROUP BY 1, 2, 3
),
new_patients_monthly AS (
    SELECT
        clinic_id,
        EXTRACT(year FROM registration_date) AS reg_year,
        EXTRACT(month FROM registration_date) AS reg_month,
        COUNT(DISTINCT patient_id) AS new_patients_count
    FROM silver.stg_vet_patient
    GROUP BY 1, 2, 3
)
SELECT
    COALESCE(a.clinic_id, b.clinic_id) AS clinic_id,
    c.clinic_name,
    c.area AS clinic_area,
    c.state AS clinic_state,
    COALESCE(a.invoice_year, b.year) AS budget_year,
    COALESCE(a.invoice_month, b.month) AS budget_month,
    COALESCE(a.total_invoiced, 0.0) AS actual_revenue,
    COALESCE(a.insurance_invoiced, 0.0) AS actual_insurance_revenue,
    COALESCE(a.self_pay_invoiced, 0.0) AS actual_self_pay_revenue,
    COALESCE(a.total_paid, 0.0) AS actual_paid,
    CASE 
        WHEN COALESCE(a.total_invoiced, 0.0) > 0 
        THEN COALESCE(a.total_paid, 0.0) / a.total_invoiced 
        ELSE 0.0 
    END AS collection_rate,
    COALESCE(a.total_appointments, 0) AS actual_appointments,
    COALESCE(n.new_patients_count, 0) AS actual_new_patients,
    COALESCE(b.target_revenue, 0.0) AS target_revenue,
    COALESCE(b.target_appointments, 0) AS target_appointments,
    COALESCE(b.target_new_patients, 0) AS target_new_patients,
    COALESCE(a.total_invoiced, 0.0) - COALESCE(b.target_revenue, 0.0) AS revenue_variance,
    COALESCE(a.total_appointments, 0) - COALESCE(b.target_appointments, 0) AS appointments_variance,
    COALESCE(n.new_patients_count, 0) - COALESCE(b.target_new_patients, 0) AS new_patients_variance
FROM actuals a
FULL OUTER JOIN gold.ref_core_budget_target b
    ON a.clinic_id = b.clinic_id
    AND a.invoice_year = b.year
    AND a.invoice_month = b.month
LEFT JOIN (SELECT DISTINCT clinic_id, clinic_name, area, state FROM silver.stg_vet_clinic WHERE is_current = TRUE) c
    ON COALESCE(a.clinic_id, b.clinic_id) = c.clinic_id
LEFT JOIN new_patients_monthly n
    ON COALESCE(a.clinic_id, b.clinic_id) = n.clinic_id
    AND COALESCE(a.invoice_year, b.year) = n.reg_year
    AND COALESCE(a.invoice_month, b.month) = n.reg_month;

-- PHASE_BREAK

-- Analytical View for Duplicate Patients (Requirement 5)
CREATE OR REPLACE VIEW gold.v_clin_duplicate_patient_exceptions AS
WITH patient_details AS (
    SELECT
        p.patient_id,
        p.patient_name,
        p.species,
        p.date_of_birth,
        p.owner_id,
        o.first_name AS owner_first_name,
        o.last_name AS owner_last_name,
        o.phone AS owner_phone,
        p.clinic_id,
        c.clinic_name
    FROM silver.stg_vet_patient p
    JOIN silver.stg_vet_owner o ON p.owner_id = o.owner_id
    JOIN silver.stg_vet_clinic c ON p.clinic_id = c.clinic_id
)
SELECT
    p1.patient_id AS patient_id_1,
    p1.patient_name AS patient_name_1,
    p1.species AS species_1,
    p1.date_of_birth AS dob_1,
    p1.clinic_name AS clinic_1,
    p1.owner_last_name AS owner_last_name_1,
    p1.owner_phone AS owner_phone_1,
    p2.patient_id AS patient_id_2,
    p2.patient_name AS patient_name_2,
    p2.species AS species_2,
    p2.date_of_birth AS dob_2,
    p2.clinic_name AS clinic_2,
    p2.owner_last_name AS owner_last_name_2,
    p2.owner_phone AS owner_phone_2,
    CASE
        WHEN LOWER(p1.patient_name) = LOWER(p2.patient_name) AND p1.species = p2.species AND p1.date_of_birth = p2.date_of_birth THEN 'Same Name, Species, and DOB'
        WHEN p1.owner_phone = p2.owner_phone AND p1.owner_id <> p2.owner_id THEN 'Same Owner Phone Number'
        WHEN LOWER(p1.patient_name) = LOWER(p2.patient_name) AND levenshtein(LOWER(p1.owner_last_name), LOWER(p2.owner_last_name)) <= 2 AND p1.owner_id <> p2.owner_id THEN 'Same Patient Name and Similar Owner Last Name'
        ELSE 'Other Match'
    END AS match_reason
FROM patient_details p1
JOIN patient_details p2
    ON p1.patient_id < p2.patient_id
WHERE
    (LOWER(p1.patient_name) = LOWER(p2.patient_name) AND p1.species = p2.species AND p1.date_of_birth = p2.date_of_birth)
    OR
    (p1.owner_phone = p2.owner_phone AND p1.owner_id <> p2.owner_id)
    OR
    (LOWER(p1.patient_name) = LOWER(p2.patient_name) AND levenshtein(LOWER(p1.owner_last_name), LOWER(p2.owner_last_name)) <= 2 AND p1.owner_id <> p2.owner_id);
