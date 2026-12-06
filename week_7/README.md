# Week 7 Graded Assignment 6: Event-Driven Workflow on GCP

**Name:** Ayan Hussain
**Student ID:** 23f1000932

## What this project does

This project builds an event-driven pipeline on Google Cloud. When a text file is uploaded to a Cloud Storage bucket, nothing is run by hand. A Cloud Function notices the upload and publishes a small message about the file to a Pub/Sub topic. That one message is then delivered to three independent subscribers: a Cloud Function, a Compute Engine VM, and a script on my local machine. Each subscriber reads the file from the bucket, finds the longest line (or lines, if there is a tie), and writes its own result file back to the bucket. It also prints the result in its console.

## How it flows

```
 Upload input/sample.txt to GCS bucket
                 |
                 v
     publisher-fn (Cloud Function, GCS trigger)
                 |  publishes JSON {bucket, name, size, uploaded_at}
                 v
        Pub/Sub topic: file-events
        |            |              |
        v            v              v
 subscriber-fn     vm-sub        local-sub
 (Cloud Function)  (VM script)   (laptop script)
        |            |              |
        +------------+--------------+
                     v
   Each reads the file from GCS, finds the longest line(s),
   writes output/<file>_<cf|vm|local>_output.txt and logs to console
```

## GCP resources used

| Resource | Name |
|---|---|
| Project | project-2b7136c4-fbc0-4466-b66 |
| Bucket | week7-bucket--2b7136c4-fbc0-4466-b66 (us-central1) |
| Pub/Sub topic | file-events |
| Pull subscriptions | vm-sub, local-sub |
| Publisher function | publisher-fn (Gen2, Python 3.12, GCS finalize trigger) |
| Subscriber function | subscriber-fn (Gen2, Python 3.12, Pub/Sub trigger on file-events) |
| VM | week7-vm (e2-micro, Debian 12, us-central1-a) |

The Cloud Function subscriber gets its own subscription automatically when it is deployed with a Pub/Sub trigger. The VM and local scripts each use their own pull subscription, which is what keeps the three subscribers independent: every one of them receives its own copy of every message.

## Files in this submission

| File | What it is |
|---|---|
| `publisher_function.py` | Cloud Function that fires on upload and publishes the file metadata to Pub/Sub |
| `subscriber_function.py` | Cloud Function subscriber (logic runs inside GCP) |
| `vm_subscriber.py` | Subscriber script that runs on the Compute Engine VM |
| `local_subscriber.py` | The same script, run on my laptop (only the subscription name and label differ) |
| `sample.txt` | Input file, with two lines tied for the longest length |
| `sample.txt_cf_output.txt`, `_vm_output.txt`, `_local_output.txt` | The three outputs downloaded from GCS |

## The processing logic

All three subscribers use the same function. It splits the file into lines, takes the maximum of the line lengths, and keeps every line whose length equals that maximum, so ties are all included.

```python
lines = text.splitlines()
max_len = max((len(l) for l in lines), default=0)
longest = [l for l in lines if len(l) == max_len]
```

Each output file contains the input file name, the maximum line length, and the longest line(s).

## Input and expected result

`sample.txt` has six lines. Two of them are padded to exactly 70 characters, so the tie case is tested:

```
Input file: input/sample.txt
Maximum line length: 70
Longest line(s):
1. Pub/Sub delivers this message to every independent subscriber.........
2. Cloud Functions, a VM and a local machine all process this file-------
```

All three subscribers produced this same result.

## A few design decisions

The bucket uses two prefixes, `input/` and `output/`. The publisher ignores anything that is not under `input/`, so writing the output files can never trigger the workflow again in a loop. Each subscriber writes to a different file name (`_cf_`, `_vm_`, `_local_`), so the outputs never overwrite each other.

The VM script runs as the VM's default service account, which needed the Pub/Sub Subscriber role added before it could read from `vm-sub`. The local script authenticates with Application Default Credentials from `gcloud auth application-default login`, so no key file is stored anywhere.

## How to run it

1. Create the bucket, the `file-events` topic, and the `vm-sub` and `local-sub` subscriptions.
2. Deploy `publisher-fn` with a bucket trigger and `subscriber-fn` with a topic trigger (`gcloud functions deploy ... --gen2`).
3. Create the VM with the `cloud-platform` scope, install `google-cloud-pubsub` and `google-cloud-storage` in a virtual environment, and run `python vm_subscriber.py`.
4. On the laptop, run `gcloud auth application-default login`, install the same two libraries, and run `python local_subscriber.py`.
5. Upload the file: `gcloud storage cp sample.txt gs://<bucket>/input/sample.txt`.
6. Watch the VM terminal, the local terminal, and the Cloud Function logs print the result, then check `output/` in the bucket for the three result files.

## Screenshots and screencast

The screenshots cover the Pub/Sub topic and subscriptions, both Cloud Functions, the VM run, the local run, and the bucket before and after the upload. The screencast shows the whole flow from the upload to the three results appearing.
