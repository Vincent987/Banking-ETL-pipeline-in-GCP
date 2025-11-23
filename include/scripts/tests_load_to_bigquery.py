# include/scripts/load_to_bigquery.py
import os
from google.cloud import bigquery

def load_gcs_to_bq(gcs_uri: str, dataset_id: str, table_id: str, project_id: str = None):
    """
    Load newline-delimited JSON from GCS into BigQuery.
    Returns fully-qualified table name 'project.dataset.table'.
    """
    project = project_id or os.getenv("GCP_PROJECT_ID")
    if not project:
        raise ValueError("project_id must be provided either as argument or via GCP_PROJECT_ID env var")

    client = bigquery.Client(project=project)

    dataset_ref = client.dataset(dataset_id)
    table_ref = dataset_ref.table(table_id)

    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        autodetect=True,
    )

    load_job = client.load_table_from_uri(gcs_uri, table_ref, job_config=job_config)
    load_job.result()  # wait for job to finish

    table = client.get_table(table_ref)
    print(f"Loaded {table.num_rows} rows into {project}.{dataset_id}.{table_id}")
    return f"{project}.{dataset_id}.{table_id}"
