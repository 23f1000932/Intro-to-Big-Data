import functions_framework
from google.cloud import dataproc_v1

PROJECT_ID = "project-2b7136c4-fbc0-4466-b66"
REGION = "us-central1"
CLUSTER = "week9-cluster"
BUCKET = "ayan-week9-bucket-1234"
MODEL_PATH = f"gs://{BUCKET}/model/decision_tree_mnist"
PREDICT_SCRIPT = f"gs://{BUCKET}/code/predict.py"


@functions_framework.cloud_event
def trigger_dataproc(cloud_event):
    data = cloud_event.data
    bucket = data["bucket"]
    name = data["name"]
    print(f"Event received: gs://{bucket}/{name}")

    # Only react to CSVs uploaded into test/ (ignore everything else)
    if not name.startswith("test/") or not name.lower().endswith(".csv"):
        print("Ignored: not a CSV in test/")
        return

    csv_path = f"gs://{bucket}/{name}"
    client = dataproc_v1.JobControllerClient(
        client_options={"api_endpoint": f"{REGION}-dataproc.googleapis.com:443"}
    )
    job = {
        "placement": {"cluster_name": CLUSTER},
        "pyspark_job": {
            "main_python_file_uri": PREDICT_SCRIPT,
            "args": [MODEL_PATH, csv_path],
        },
    }
    result = client.submit_job(
        request={"project_id": PROJECT_ID, "region": REGION, "job": job}
    )
    job_id = result.reference.job_id
    print(f"Submitted Dataproc job {job_id}")
    print(f"  model: {MODEL_PATH}")
    print(f"  test file: {csv_path}")
