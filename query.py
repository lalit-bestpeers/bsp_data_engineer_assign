# pyrefly: ignore [missing-import]
"""
Pipeline Verification Script

Run after bronze ingest, silver transform, and gold transform to verify results.

Usage:
    uv run python query.py
"""

import duckdb

con = duckdb.connect("data/pawsfirst.duckdb")

print("=" * 60)
print("SILVER LAYER — Staging Views (row counts)")
print("=" * 60)
for view in [
    "stg_vet_clinic",
    "stg_vet_owner",
    "stg_vet_provider",
    "stg_vet_patient",
    "stg_vet_appointment",
    "stg_vet_referral",
    "stg_vet_invoice",
]:
    count = con.execute(f"SELECT COUNT(*) FROM silver.{view}").fetchone()[0]
    print(f"  silver.{view}: {count:>8,} rows")

print()
print("=" * 60)
print("GOLD LAYER — Dimensions & Facts (row counts)")
print("=" * 60)
for table in [
    "dim_core_clinic",
    "dim_clin_provider",
    "dim_clin_patient",
    "fact_clin_appointment",
    "fact_fin_invoice",
    "ref_core_budget_target",
    "agg_clin_clinic_weekly",
]:
    count = con.execute(f"SELECT COUNT(*) FROM gold.{table}").fetchone()[0]
    print(f"  gold.{table}: {count:>8,} rows")

print()
print("=" * 60)
print("SAMPLE DATA — gold.dim_core_clinic (SCD2 versions)")
print("=" * 60)
rows = con.execute("""
    SELECT clinic_sk, clinic_id, clinic_name, area, is_current,
           effective_start, effective_end
    FROM gold.dim_core_clinic
    ORDER BY clinic_id, effective_start
    LIMIT 15
""").fetchall()
for r in rows:
    print(f"  {r[0]!s:.8}  clinic={r[1]}  {r[2]:25s}  area={r[3]:6s}  "
          f"current={r[4]}  {str(r[5])[:19]}  end={str(r[6])[:19] if r[6] else 'NULL'}")

print()
print("=" * 60)
print("SAMPLE DATA — gold.fact_clin_appointment (latest 10)")
print("=" * 60)
rows = con.execute("""
    SELECT a.appointment_id, a.status, a.appointment_date,
           a.is_completed, a.is_cancelled, a.is_no_show,
           a.service_code, a.service_fee
    FROM gold.fact_clin_appointment a
    ORDER BY a.appointment_date DESC
    LIMIT 10
""").fetchall()
for r in rows:
    print(f"  appt={r[0]}  {str(r[2])[:10]}  {r[1]:12s}  "
          f"done={r[3]}  canc={r[4]}  noshow={r[5]}  "
          f"{r[6]:6s}  ${r[7]}")

print()
print("=" * 60)
print("ANALYTICAL VIEW — v_pipe_funnel_summary (top 5 rows)")
print("=" * 60)
rows = con.execute("""
    SELECT funnel_month, clinic_id, referral_source,
           count_inquiries, count_consultations, count_registrations, count_active,
           round(inquiry_to_consultation_rate, 3) AS inq_to_cons,
           round(consultation_to_registration_rate, 3) AS cons_to_reg,
           round(registration_to_active_rate, 3) AS reg_to_act
    FROM gold.v_pipe_funnel_summary
    ORDER BY funnel_month DESC, clinic_id
    LIMIT 5
""").fetchall()
for r in rows:
    print(f"  {str(r[0])[:7]}  clinic={r[1]}  src={r[2]:10s}  "
          f"{r[3]} -> {r[4]} -> {r[5]} -> {r[6]}  "
          f"rates: {r[7]:.1%} -> {r[8]:.1%} -> {r[9]:.1%}")

print()
print("=" * 60)
print("ANALYTICAL VIEW — v_fin_revenue_by_clinic_monthly (top 5 rows)")
print("=" * 60)
rows = con.execute("""
    SELECT clinic_name, budget_year, budget_month,
           round(actual_revenue, 0) AS revenue,
           round(target_revenue, 0) AS target,
           round(revenue_variance, 0) AS variance,
           round(collection_rate, 3) AS collection
    FROM gold.v_fin_revenue_by_clinic_monthly
    ORDER BY budget_year, budget_month, clinic_name
    LIMIT 5
""").fetchall()
for r in rows:
    print(f"  {r[0]:20s}  {r[1]}-{r[2]:02d}  "
          f"rev={r[3]:>8,.0f}  tgt={r[4]:>8,.0f}  "
          f"var={r[5]:>+8,.0f}  collect={r[6]:.1%}")

print()
print("=" * 60)
print("ANALYTICAL VIEW — v_clin_duplicate_patient_exceptions (top 5)")
print("=" * 60)
rows = con.execute("""
    SELECT patient_id_1, patient_name_1, patient_id_2, patient_name_2,
           match_reason
    FROM gold.v_clin_duplicate_patient_exceptions
    LIMIT 5
""").fetchall()
for r in rows:
    print(f"  #{r[0]} '{r[1]:15s}'  vs  #{r[2]} '{r[3]:15s}'  -- {r[4]}")

print()
print("=" * 60)
print("AGGREGATE — agg_clin_clinic_weekly (top 5 busy weeks)")
print("=" * 60)
rows = con.execute("""
    SELECT week_start_date, clinic_name, total_appointments,
           round(completion_rate, 3) AS comp_rate,
           round(cancellation_rate, 3) AS canc_rate,
           round(no_show_rate, 3) AS noshow_rate
    FROM gold.agg_clin_clinic_weekly
    ORDER BY total_appointments DESC
    LIMIT 5
""").fetchall()
for r in rows:
    print(f"  {str(r[0])[:10]}  {r[1]:20s}  {r[2]:3d} appts  "
          f"comp={r[3]:.1%}  canc={r[4]:.1%}  noshow={r[5]:.1%}")

con.close()
print()
print("Verification complete - gold layer is populated and queryable.")
