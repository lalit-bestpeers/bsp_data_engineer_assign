-- Migration 0002: Create silver staging views
-- Cleaned, deduplicated views over bronze tables

CREATE SCHEMA IF NOT EXISTS silver;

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
FROM bronze.vet_clinic;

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
    AND c.is_current = TRUE;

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
  AND (c.closed_date IS NULL OR a.appointment_date <= c.closed_date);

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
  AND (prev_stage_order IS NULL OR stage_order > prev_stage_order);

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
FROM bronze.vet_owner;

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
FROM bronze.vet_provider;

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
LEFT JOIN clinic_active m ON i.clinic_id = m.original_clinic_id;
