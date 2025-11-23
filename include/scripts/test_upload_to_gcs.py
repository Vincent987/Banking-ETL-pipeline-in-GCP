import os

def upload_to_gcs(local_path, bucket_name):
    file_name = os.path.basename(local_path)
    gcs_uri = f"gs://{bucket_name}/loan_raw/{file_name}"
    print(f"Uploading {local_path} → {gcs_uri}")
    # simulate delay
    return gcs_uri
