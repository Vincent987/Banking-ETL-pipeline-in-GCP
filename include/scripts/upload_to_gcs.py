from google.cloud import storage
import os

def upload_to_gcs(local_path: str, bucket_name: str, destination: str) -> str:
    client = storage.Client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(destination)
    blob.upload_from_filename(local_path)
    gcs_uri = f"gs://{bucket_name}/{destination}"
    print(f"Uploaded {local_path} -> {gcs_uri}")
    return gcs_uri
