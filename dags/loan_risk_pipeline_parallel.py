# dags/loan_risk_pipeline_realistic.py
from airflow.decorators import dag, task                                             # calling @dag and @task decorator. these are from modern Airflow API (TaskFlow API). They let you define DAGs and tasks using Python functions instead of older `PythonOperator` style.
from airflow.utils.trigger_rule import TriggerRule                                   # defines when a downstream task runs (e.g. only if all parents succeed, or even if some fail). example: "run validation even if one upstream task failed".
from datetime import datetime, timedelta                                             # for timestamp purpose.
import os                                                                            # used for handling file paths, directories, or environment variables
import subprocess                                                                    # allows to run shell commands from python. example: `subprocess.run(["python", "extract_loans.py"])`

# helper scripts (must exist with these function signatures)                         # calling custom python function inside `include/scripts/` directory.
from include.scripts.extract_loans import extract_loans
from include.scripts.extract_customers import extract_customers
from include.scripts.extract_payments import extract_payments
from include.scripts.upload_to_gcs import upload_to_gcs
from include.scripts.load_to_bq import load_to_bq
from include.scripts.validate_data import validate_data

# These lines fetch environment variables so that DAG doesn't hardcode sensitive or environment-specific values (like project names, paths, or bucket names).
PROJECT_ID = os.getenv("GCP_PROJECT_ID")                                            # Google Cloud Platform - Project ID
DBT_PROJECT_DIR = os.getenv("DBT_PROJECT_DIR")                                      # DBT Project Directory
DBT_PROFILES_DIR = os.getenv("DBT_PROFILES_DIR")                                    # DBT Profiles Directory
GCS_BUCKET = os.getenv("GCS_BUCKET")                                                # Google Cloud Storage - Bucket Name
BQ_TABLE_LOANS = os.getenv("BQ_TABLE_LOANS")                                        # Loans Table Name in BigQuery
BQ_TABLE_CUSTOMERS = os.getenv("BQ_TABLE_CUSTOMERS")                                # Customers Table Name in BigQuery
BQ_TABLE_PAYMENTS = os.getenv("BQ_TABLE_PAYMENTS")                                  # Payments Table Name in BigQuery


@dag(                                                                               # transforms a python function (that define next) into a DAG object in Airflow.
    dag_id="loan_risk_pipeline_realistic",                                          # unique identifier of the DAG (how the DAG will appear in the Airflow UI).
    description="Load 3 raw tables (parallel) -> dbt transforms -> validate -> notify",    # short summary shown in the Airflow UI.
    schedule="@daily",                                                              # frequency of DAG execution. `@daily` is a built-in Airflow cron preset. can use CRON also.
    start_date=datetime.now() - timedelta(days=1),                                  # sets the first execution date of the DAG. here's saying "start from yesterday". Why yesterday? because Airflow's scheduler runs tasks for logical dates in the past. Example: if you start today, it'll consider "yesterday's data" as the first logical run. So the DAG behavior is deterministic (Airflow best practice).
    catchup=False,                                                                  # tells Airflow not to retroactively run all missed DAG runs since start_date. // so if your scheduler starts today, it'll only execute today's run, not all days between `start_date` and now. perfect choice for modern ETL pipelines where only the latest daily run matters.
    tags=["banking", "etl", "dbt", "bigquery"],                                     # tags that shown in AIrflow UI.
)
def loan_risk_pipeline_realistic():

    # ---- Extract tasks (parallel) ----
    @task()
    def extract_loans_task():
        out = "/usr/local/airflow/include/data/loans.json"
        return extract_loans(out)

    @task()
    def extract_customers_task():
        out = "/usr/local/airflow/include/data/customers.json"
        return extract_customers(out)

    @task()
    def extract_payments_task():
        out = "/usr/local/airflow/include/data/payments.json"
        return extract_payments(out)

    # ---- Upload tasks (parallel) ----
    @task()
    def upload_loans_task(local_path: str):
        # upload_to_gcs(local_path, bucket_name, destination_path)
        return upload_to_gcs(local_path, GCS_BUCKET, destination="raw/loans.json")

    @task()
    def upload_customers_task(local_path: str):
        return upload_to_gcs(local_path, GCS_BUCKET, destination="raw/customers.json")

    @task()
    def upload_payments_task(local_path: str):
        return upload_to_gcs(local_path, GCS_BUCKET, destination="raw/payments.json")

    # ---- Load to BigQuery tasks (parallel) ----
    @task()
    def load_loans_bq(gcs_uri: str):
        return load_to_bq(gcs_uri, project_id=PROJECT_ID, table_name=BQ_TABLE_LOANS)

    @task()
    def load_customers_bq(gcs_uri: str):
        return load_to_bq(gcs_uri, project_id=PROJECT_ID, table_name=BQ_TABLE_CUSTOMERS)

    @task()
    def load_payments_bq(gcs_uri: str):
        return load_to_bq(gcs_uri, project_id=PROJECT_ID, table_name=BQ_TABLE_PAYMENTS)

    # ---- Run dbt (waits for all 3 loads) ----
    @task()
    def run_dbt_models():
        print("🏗 Running dbt models (staging -> marts)...")
        cmd = ["dbt", "run", "--project-dir", DBT_PROJECT_DIR, "--profiles-dir", DBT_PROFILES_DIR, "-s", "+mart_loans_performance"]
        result = subprocess.run(cmd, capture_output=True, text=True)
        print(result.stdout)
        if result.returncode != 0:
            print(result.stderr)
            raise Exception("dbt run failed")
        return "Successfully built and tested dbt models"

    # ---- Validation & notifications ----
    @task()
    def validation_task():
        validate_data()
        return "validation_success"

    @task(trigger_rule=TriggerRule.ALL_SUCCESS)
    def notify_success():
        print("✅ Loan Risk Pipeline completed successfully!")

    @task(trigger_rule=TriggerRule.ONE_FAILED)
    def notify_failure():
        print("❌ Loan Risk Pipeline failed. Check logs.")

    # --- DAG wiring ---
    loans_local = extract_loans_task()
    customers_local = extract_customers_task()
    payments_local = extract_payments_task()

    loans_gcs = upload_loans_task(loans_local)
    customers_gcs = upload_customers_task(customers_local)
    payments_gcs = upload_payments_task(payments_local)

    loans_bq = load_loans_bq(loans_gcs)
    customers_bq = load_customers_bq(customers_gcs)
    payments_bq = load_payments_bq(payments_gcs)

    # Wait for all three raw table loads, then run dbt and validation
    [loans_bq, customers_bq, payments_bq] >> run_dbt_models() >> validation_task() >> [notify_success(), notify_failure()]


loan_risk_pipeline_realistic()
