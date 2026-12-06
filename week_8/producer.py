import sys, json, time, csv, io
from kafka import KafkaProducer
from google.cloud import storage

PRODUCER_ID = sys.argv[1]
BOOTSTRAP = "10.128.0.16:9092"
BUCKET = "ayan-week8-bucket-1234"
TOPIC = "stream-topic"
TOTAL, BATCH, PAUSE = 1000, 10, 10

blob = storage.Client().bucket(BUCKET).blob("input_data.csv")
rows = list(csv.DictReader(io.StringIO(blob.download_as_text())))[:TOTAL]

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

sent = 0
while sent < TOTAL:
    for row in rows[sent:sent + BATCH]:
        producer.send(TOPIC, {"producer_id": PRODUCER_ID, **row})
    producer.flush()
    sent += BATCH
    print(f"[{PRODUCER_ID}] sent {sent}/{TOTAL}", flush=True)
    if sent < TOTAL:
        time.sleep(PAUSE)

print(f"[{PRODUCER_ID}] done, {sent} records published")
producer.close()