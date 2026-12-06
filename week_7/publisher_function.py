import json
import functions_framework
from google.cloud import pubsub_v1

PROJECT_ID = "project-2b7136c4-fbc0-4466-b66"
TOPIC_ID = "file-events"

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID)


@functions_framework.cloud_event
def publish_file_info(cloud_event):
    data = cloud_event.data
    bucket = data["bucket"]
    name = data["name"]

    # Only react to uploads in input/ so outputs never re-trigger the workflow
    if not name.startswith("input/") or name.endswith("/"):
        print(f"Ignoring {name}")
        return

    payload = {
        "bucket": bucket,
        "name": name,
        "size": data.get("size"),
        "uploaded_at": data.get("timeCreated"),
    }
    future = publisher.publish(topic_path, json.dumps(payload).encode("utf-8"))
    print(f"Published {payload} -> message id {future.result()}")
