# Week 8 Graded Assignment 7: Streaming Pipeline with Kafka and Spark Structured Streaming on GCP

**Author:** Ayan Hussain
**Project:** `project-2b7136c4-fbc0-4466-b66` | **Region:** `us-central1` (zone `us-central1-a`)

## Overview

This project builds a streaming pipeline on Google Cloud in which every component runs on its own resource. Two producers publish records to a Kafka topic, and a Spark Structured Streaming job on Dataproc reads that topic every 5 seconds and prints how many rows arrived in the last 10 seconds, both per producer and in total.

```
 producer-1 ─┐
             ├──> Kafka broker (kafka-vm) ──> Spark Structured Streaming (Dataproc)
 producer-2 ─┘      topic: stream-topic         prints 10-second window counts
 (producer-vm)      10.128.0.16:9092
        ^
        └── reads input_data.csv from Cloud Storage
```

## Resources

| Component | Resource | Details |
|---|---|---|
| Kafka broker | Compute Engine VM `kafka-vm` | e2-medium, Debian 12, Kafka 3.7.0 (KRaft mode), internal IP 10.128.0.16 |
| Producers | Compute Engine VM `producer-vm` | e2-small, Debian 12, Python venv with `kafka-python` and `google-cloud-storage` |
| Consumer | Dataproc cluster `week8-cluster` | single node, image 2.2-debian12, Spark 3.5.3, Scala 2.12 |
| Input data | Cloud Storage bucket `ayan-week8-bucket-1234` | `input_data.csv` (1200 rows plus header) |

All three compute resources are in the default VPC, so they talk to each other over internal IPs.

## Files

| File | Purpose |
|---|---|
| `producer.py` | Reads the CSV from the bucket and publishes 10 records every 10 seconds, stopping after 1000 records |
| `consumer.py` | Spark Structured Streaming job that reads the topic every 5 seconds and prints 10-second window counts |

## How it works

### Input file
`input_data.csv` has columns `id`, `user`, `amount` and 1200 rows of generated data, uploaded to the bucket. Each producer sends the first 1000 rows.

### Kafka broker
Kafka runs on its own VM in KRaft mode, so no separate ZooKeeper is needed. The topic `stream-topic` has 2 partitions and replication factor 1. The broker listens on all interfaces and sets `advertised.listeners` to the VM's internal IP (`10.128.0.16:9092`). This is what lets the producer VM and Dataproc reconnect to the broker correctly; with the default `localhost` they would fail.

### Producer (`producer.py`)
Run as `python3 producer.py <producer-name>`. It downloads the CSV from the bucket, then loops: send a batch of 10 JSON messages, flush, wait 10 seconds. It stops after 1000 records (100 batches, roughly 17 minutes). Each message carries a `producer_id` field, which is how the consumer and the Kafka console show that both producers are being ingested. Two instances (`producer-1` and `producer-2`) were run at the same time in separate terminal windows.

### Consumer (`consumer.py`)
The job reads `stream-topic` with the Kafka source and parses the JSON value. It uses the Kafka message timestamp as event time, with a 10-second watermark, and runs two queries on a 5-second trigger:

1. Counts per 10-second window and per `producer_id` (column `rows_last_10s`).
2. Total count per 10-second window (column `total_rows_last_10s`).

The windows are 10 seconds long and slide every 5 seconds, so each trigger shows the latest "last 10 seconds" count. Both queries write to the console in update mode. The consumer starts with `startingOffsets=latest`, so it should be started before the producers.

## How to run

1. Start Kafka on `kafka-vm`:
   ```bash
   cd kafka_2.13-3.7.0
   bin/kafka-server-start.sh -daemon config/kraft/server.properties
   bin/kafka-topics.sh --create --topic stream-topic --bootstrap-server localhost:9092 --partitions 2 --replication-factor 1
   ```
2. Start the consumer on the Dataproc master (`week8-cluster-m`):
   ```bash
   JARS=$(ls ~/jars/*.jar | tr '\n' ',' | sed 's/,$//')
   spark-submit --conf spark.sql.shuffle.partitions=4 --jars $JARS consumer.py
   ```
3. Start both producers on `producer-vm`, one per terminal window:
   ```bash
   source venv/bin/activate
   python3 producer.py producer-1
   python3 producer.py producer-2
   ```
4. Optional check on `kafka-vm`, in a fourth window:
   ```bash
   bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic stream-topic
   ```
   Messages from `producer-1` and `producer-2` appear interleaved on the same topic.

## Setup notes and issues solved

- **Kafka connector jars.** The Dataproc master could not reach Maven Central, so `--packages` timed out. The four required jars (`spark-sql-kafka-0-10_2.12-3.5.3`, `spark-token-provider-kafka-0-10_2.12-3.5.3`, `kafka-clients-3.4.1`, `commons-pool2-2.11.1`) were downloaded in Cloud Shell, stored in the bucket, copied to the master and passed with `--jars`.
- **Streaming state location.** Without a checkpoint location, Spark tried to create window state under `/tmp` and the executors were not allowed to write there. The queries use an explicit `checkpointLocation`. A GCS checkpoint turned out to be very slow for this workload (batches fell far behind the 5-second trigger), so the final version points to HDFS on the cluster (`hdfs:///tmp/week8_ckpt`) and runs with `spark.sql.shuffle.partitions=4`.
- **Message order.** Because the topic has 2 partitions, the console consumer shows record ids slightly out of order. Kafka only guarantees order within a partition, and this does not affect the counts.
- **Permissions.** Creating the Dataproc cluster has to be done from Cloud Shell, not from a VM, because the VM's service account has limited scopes.

## Clean up

```bash
gcloud dataproc clusters delete week8-cluster --region=us-central1 --quiet
gcloud compute instances delete kafka-vm producer-vm --zone=us-central1-a --quiet
gsutil -m rm -r gs://ayan-week8-bucket-1234
```
