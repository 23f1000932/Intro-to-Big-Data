import base64
import json
import os
import functions_framework
from google.cloud import storage

SOURCE = "cf"
client = storage.Client()


def find_longest_lines(text):
    lines = text.splitlines()
    max_len = max((len(l) for l in lines), default=0)
    return max_len, [l for l in lines if len(l) == max_len]


@functions_framework.cloud_event
def process_message(cloud_event):
    raw = base64.b64decode(cloud_event.data["message"]["data"]).decode("utf-8")
    info = json.loads(raw)
    bucket_name, file_name = info["bucket"], info["name"]
    print(f"[{SOURCE}] Received message: {info}")

    bucket = client.bucket(bucket_name)
    text = bucket.blob(file_name).download_as_text()
    max_len, longest = find_longest_lines(text)

    result = f"Input file: {file_name}\nMaximum line length: {max_len}\nLongest line(s):\n"
    result += "\n".join(f"{i}. {l}" for i, l in enumerate(longest, 1)) + "\n"
    print(f"[{SOURCE}] Result:\n{result}")

    out_name = f"output/{os.path.basename(file_name)}_{SOURCE}_output.txt"
    bucket.blob(out_name).upload_from_string(result)
    print(f"[{SOURCE}] Saved gs://{bucket_name}/{out_name}")
