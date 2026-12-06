import json
import os
from google.cloud import pubsub_v1, storage

PROJECT_ID = "project-2b7136c4-fbc0-4466-b66"
SUBSCRIPTION_ID = "local-sub"
SOURCE = "local"

storage_client = storage.Client(project=PROJECT_ID)


def find_longest_lines(text):
    lines = text.splitlines()
    max_len = max((len(l) for l in lines), default=0)
    return max_len, [l for l in lines if len(l) == max_len]


def callback(message):
    info = json.loads(message.data.decode("utf-8"))
    bucket_name, file_name = info["bucket"], info["name"]
    print(f"[{SOURCE}] Received message: {info}")

    bucket = storage_client.bucket(bucket_name)
    text = bucket.blob(file_name).download_as_text()
    max_len, longest = find_longest_lines(text)

    result = f"Input file: {file_name}\nMaximum line length: {max_len}\nLongest line(s):\n"
    result += "\n".join(f"{i}. {l}" for i, l in enumerate(longest, 1)) + "\n"
    print(f"[{SOURCE}] Result:\n{result}")

    out_name = f"output/{os.path.basename(file_name)}_{SOURCE}_output.txt"
    bucket.blob(out_name).upload_from_string(result)
    print(f"[{SOURCE}] Saved gs://{bucket_name}/{out_name}")
    message.ack()


subscriber = pubsub_v1.SubscriberClient()
path = subscriber.subscription_path(PROJECT_ID, SUBSCRIPTION_ID)
future = subscriber.subscribe(path, callback=callback)
print(f"[{SOURCE}] Listening on {path} ... (Ctrl+C to stop)")

try:
    future.result()
except KeyboardInterrupt:
    future.cancel()
