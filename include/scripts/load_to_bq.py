from google.cloud import bigquery
import os

def load_to_bq(gcs_uri: str, project_id: str, table_name: str) -> str:
    dataset = os.getenv("BQ_DATASET")
    client = bigquery.Client(project=project_id)
    table_id = f"{project_id}.{dataset}.{table_name}"
    job_config = bigquery.LoadJobConfig(source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON, autodetect=True, write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE)
    load_job = client.load_table_from_uri(gcs_uri, table_id, job_config=job_config)
    load_job.result()
    print(f"Loaded {gcs_uri} -> {table_id}")
    return table_id
