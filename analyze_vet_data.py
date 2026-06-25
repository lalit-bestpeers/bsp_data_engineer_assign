import pandas as pd
import numpy as np
from datetime import datetime
import os

# Create output directory for logs
os.makedirs('analysis_logs', exist_ok=True)

def save_table_to_txt(df, filename, title):
    """Save DataFrame as nicely formatted table in TXT file"""
    with open(f'analysis_logs/{filename}', 'w') as f:
        f.write(f"=== {title} ===\n\n")
        f.write(df.to_string(index=False))
        f.write("\n\n")

def main():
    print("Loading data...")
    
    # Load all CSVs
    appointments = pd.read_csv('data/appointments.csv')
    budgets = pd.read_csv('data/budget_targets.csv')
    clinics = pd.read_csv('data/clinics.csv')
    invoices = pd.read_csv('data/invoices.csv')
    owners = pd.read_csv('data/owners.csv')
    patients = pd.read_csv('data/patients.csv')
    providers = pd.read_csv('data/providers.csv')
    referrals = pd.read_csv('data/referrals.csv')
    
    # Basic overview
    with open('analysis_logs/data_overview.txt', 'w') as f:
        f.write("=== DATA OVERVIEW ===\n\n")
        for name, df in [('Appointments', appointments), ('Budgets', budgets), ('Clinics', clinics),
                        ('Invoices', invoices), ('Owners', owners), ('Patients', patients),
                        ('Providers', providers), ('Referrals', referrals)]:
            f.write(f"{name}: {df.shape[0]} rows, {df.shape[1]} columns\n")
            f.write(f"Columns: {list(df.columns)}\n\n")
    
    # Date parsing
    date_cols = {
        'appointments': ['appointment_date', 'scheduled_at', 'created_at', 'updated_at'],
        'invoices': ['invoice_date', 'paid_date', 'created_at', 'updated_at'],
        'patients': ['date_of_birth', 'registration_date', 'created_at', 'updated_at'],
        'clinics': ['opened_date', 'closed_date', 'updated_at'],
        'providers': ['hire_date', 'termination_date', 'updated_at'],
        'referrals': ['stage_entered_at', 'stage_exited_at', 'created_at', 'updated_at'],
        'owners': ['created_at', 'updated_at']
    }
    
    for df_name, cols in date_cols.items():
        df = locals()[df_name]
        for col in cols:
            if col in df.columns:
                df[col] = pd.to_datetime(df[col], errors='coerce')
    
    # === REVENUE ANALYSIS ===
    print("Analyzing revenue...")
    revenue_df = invoices.merge(
        appointments[['appointment_id', 'service_name', 'provider_id', 'clinic_id']], 
        on='appointment_id', how='left', suffixes=('', '_app')
    )
    
    total_revenue = invoices['amount'].sum()
    paid_revenue = invoices[invoices['status'] == 'paid']['amount'].sum()
    
    with open('analysis_logs/revenue_analysis.txt', 'w') as f:
        f.write("=== REVENUE ANALYSIS ===\n\n")
        f.write(f"Total Invoiced Amount: ${total_revenue:,.2f}\n")
        f.write(f"Total Paid Amount: ${paid_revenue:,.2f}\n")
        f.write(f"Collection Rate: {(paid_revenue / total_revenue * 100 if total_revenue > 0 else 0):.2f}%\n\n")
        
        revenue_df['clinic_id_final'] = revenue_df['clinic_id'].fillna(revenue_df.get('clinic_id_app'))
        
        # Revenue by clinic
        clinic_rev = revenue_df.groupby('clinic_id_final', dropna=False)['amount'].agg(['sum', 'count']).reset_index()
        clinic_rev.columns = ['clinic_id', 'total_revenue', 'invoice_count']
        clinic_rev = clinic_rev.sort_values('total_revenue', ascending=False)
        save_table_to_txt(clinic_rev, 'revenue_by_clinic.txt', 'Revenue by Clinic')
        
        # Revenue by service
        service_rev = revenue_df.groupby('service_name', dropna=False)['amount'].sum().reset_index()
        service_rev = service_rev.sort_values('amount', ascending=False)
        save_table_to_txt(service_rev, 'revenue_by_service.txt', 'Revenue by Service')
    
    # === APPOINTMENT ANALYSIS ===
    print("Analyzing appointments...")
    app_status = appointments['status'].value_counts().reset_index()
    app_status.columns = ['status', 'count']
    save_table_to_txt(app_status, 'appointment_status.txt', 'Appointment Status Distribution')
    
    completed = len(appointments[appointments['status'] == 'completed'])
    total_apps = len(appointments)
    completion_rate = (completed / total_apps * 100) if total_apps > 0 else 0
    
    with open('analysis_logs/appointment_analysis.txt', 'w') as f:
        f.write("=== APPOINTMENT ANALYSIS ===\n\n")
        f.write(f"Total Appointments: {total_apps}\n")
        f.write(f"Completed: {completed} ({completion_rate:.2f}%)\n")
        f.write(f"Cancelled: {len(appointments[appointments['status'] == 'cancelled'])}\n\n")
    
    # === PATIENT ANALYSIS ===
    print("Analyzing patients...")
    species_dist = patients['species'].value_counts().reset_index()
    species_dist.columns = ['species', 'count']
    save_table_to_txt(species_dist, 'patient_species.txt', 'Patients by Species')
    
    patients['age_years'] = (pd.Timestamp.now() - patients['date_of_birth']).dt.days / 365.25
    age_stats = patients['age_years'].describe()
    with open('analysis_logs/patient_demographics.txt', 'w') as f:
        f.write("=== PATIENT DEMOGRAPHICS ===\n\n")
        f.write("Age Statistics:\n")
        f.write(age_stats.to_string())
        f.write("\n\n")
    
    # === CLINIC, PROVIDER, REFERRAL, BUDGET ===
    print("Analyzing clinics, providers, referrals and budgets...")
    save_table_to_txt(clinics, 'clinics_info.txt', 'Clinics Information')
    save_table_to_txt(providers, 'providers_info.txt', 'Providers Information')
    
    source_counts = referrals['referral_source'].value_counts().reset_index()
    source_counts.columns = ['source', 'count']
    save_table_to_txt(source_counts, 'referral_sources.txt', 'Referral Sources')
    
    with open('analysis_logs/budget_analysis.txt', 'w') as f:
        f.write("=== BUDGET ANALYSIS ===\n\n")
        f.write("Note: Limited sample data available for comparison.\n")
        f.write(budgets.to_string(index=False))
        f.write("\n\n")
    
    # === COMPREHENSIVE SUMMARY ===
    with open('analysis_logs/comprehensive_summary.txt', 'w') as f:
        f.write("VETERINARY CLINIC DATA ANALYSIS REPORT\n")
        f.write("=" * 60 + "\n\n")
        f.write(f"Generated on: {datetime.now()}\n\n")
        
        f.write("KEY METRICS:\n")
        f.write(f"- Total Revenue: ${total_revenue:,.2f}\n")
        f.write(f"- Total Appointments: {total_apps}\n")
        f.write(f"- Completion Rate: {completion_rate:.2f}%\n")
        f.write(f"- Unique Patients: {patients['patient_id'].nunique()}\n")
        f.write(f"- Unique Providers: {providers['provider_id'].nunique()}\n")
        f.write(f"- Unique Clinics: {clinics['clinic_id'].nunique()}\n\n")
        
        f.write("Detailed tables are available in the 'analysis_logs/' directory.\n")
    
    print("✅ Analysis complete! All logs saved to 'analysis_logs/' directory.")

if __name__ == "__main__":
    main()