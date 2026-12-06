# Intro to Big Data

This repository contains weekly practical assignments for the Introduction to Big Data course. The projects progress from basic file processing on Google Cloud to distributed data processing, event-driven pipelines, streaming, and machine-learning inference.

## Repository map

| Folder | Assignment | Main approach |
|---|---|---|
| [`week_2/`](./week_2/) | Find the longest lines in a text file | Python script on a Compute Engine VM reads from and writes to Cloud Storage |
| [`week_3/`](./week_3/) | Find the longest lines when a file is uploaded | Cloud Storage event triggers a Cloud Function |
| [`week_4/`](./week_4/) | Count clicks by time of day | Compare PySpark RDD and DataFrame implementations on Dataproc |
| [`week_5/`](./week_5/) | Clean, join, and analyze customer and transaction data | PySpark DataFrame transformations and aggregations |
| [`week_6/`](./week_6/) | SQL analysis and slowly changing dimensions | SparkSQL queries implement aggregations and SCD Type I/II |
| [`week_7/`](./week_7/) | Distribute file-processing work to multiple subscribers | Cloud Storage event, Pub/Sub, Cloud Functions, VM, and local subscriber |
| [`week_8/`](./week_8/) | Process a Kafka data stream | Kafka producers feed Spark Structured Streaming on Dataproc |
| [`week_9/`](./week_9/) | Train a decision tree and trigger predictions | Spark ML CrossValidator training plus Cloud Function-triggered Dataproc inference |

Each week's README has the detailed assignment background, setup and execution steps, cloud resources, and results.

## Week 2 — Longest lines on a VM

[`week_2/`](./week_2/) demonstrates reading and writing Cloud Storage objects from Python running on a Compute Engine VM.

**Approach:** download the text file, find its maximum line length, keep every line tied for that maximum, then upload the result.

**Contents**

- [`longest.py`](./week_2/longest.py) — Cloud Storage access and longest-line logic.
- [`sample_input.txt`](./week_2/sample_input.txt) — Sample text used to test a tie.
- [`output.txt`](./week_2/output.txt) — Result produced by the script.
- [`README.md`](./week_2/README.md) — VM setup, bucket permissions, and run notes.

## Week 3 — Event-driven longest-line function

[`week_3/`](./week_3/) turns the same longest-line task into an automatic workflow.

**Approach:** a Cloud Storage object-finalized event invokes a Cloud Function. The function downloads the uploaded text, logs the longest line or tied lines, and writes a result under `results/`. It ignores its own result objects to prevent retriggering itself indefinitely.

**Contents**

- [`main.py`](./week_3/main.py) — Cloud Function handler, `find_longest_lines`.
- [`requirements.txt`](./week_3/requirements.txt) — Function Framework and Cloud Storage dependencies.
- [`poem.txt`](./week_3/poem.txt) and [`poem_longest_lines.txt`](./week_3/poem_longest_lines.txt) — Test input and result.
- [`Log.png`](./week_3/Log.png) — Cloud Logging evidence.
- [`README.md`](./week_3/README.md) — Deployment, trigger, permissions, and test details.

## Week 4 — Click counts with PySpark

[`week_4/`](./week_4/) counts click records in four hour ranges: `0-6`, `6-12`, `12-18`, and `18-24`.

**Approach:** the program processes the input in two independent ways. The RDD implementation maps each record to a time bin and uses `reduceByKey`; the DataFrame implementation parses timestamps, derives the hour, and groups by a conditional time-bin column. Both include bins with zero clicks, and neither uses SparkSQL.

**Contents**

- [`click_counts.py`](./week_4/click_counts.py) — RDD and DataFrame implementations.
- [`rdd_output.txt`](./week_4/rdd_output.txt) and [`dataframe_output.csv`](./week_4/dataframe_output.csv) — Results from the two approaches.
- [`README.md`](./week_4/README.md) — Dataproc setup, commands, and result comparison.

## Week 5 — Customer and transaction analysis

[`week_5/`](./week_5/) cleans two deliberately messy datasets, joins them, and produces customer and city summaries using PySpark DataFrames on Dataproc. The project avoids SparkSQL.

**Approach:** load CSV values as strings, trim fields and convert blanks to nulls, attach reasons to invalid rows, and separate valid from invalid records. It handles duplicates and invalid amounts/dates, standardizes city names, derives transaction month and amount category, checks customer references, joins the cleaned data, and computes per-customer, per-city, and top-customer aggregates.

**Contents**

- [`week5_pyspark.py`](./week_5/week5_pyspark.py) — End-to-end cleaning, joining, and aggregation job.
- The source datasets are read from Google Cloud Storage; this folder contains the downloaded results listed below.
- [`cleaned_data_customers.csv`](./week_5/cleaned_data_customers.csv) and [`cleaned_data_transactions.csv`](./week_5/cleaned_data_transactions.csv) — Cleaned datasets.
- [`invalid_rows_customers.csv`](./week_5/invalid_rows_customers.csv) and [`invalid_rows_transactions.csv`](./week_5/invalid_rows_transactions.csv) — Rejected rows with validation reasons.
- [`joined_data.csv`](./week_5/joined_data.csv) — Clean customer/transaction join.
- [`aggregates_per_customer.csv`](./week_5/aggregates_per_customer.csv), [`aggregates_per_city.csv`](./week_5/aggregates_per_city.csv), and [`aggregates_top3_customers.csv`](./week_5/aggregates_top3_customers.csv) — Summary outputs.
- [`Screenshot 2026-11-11 205519.png`](./week_5/Screenshot%202026-11-11%20205519.png) — Assignment evidence.
- [`README.md`](./week_5/README.md) — Validation rules, detailed processing steps, and results.

## Week 6 — SparkSQL and slowly changing dimensions

[`week_6/`](./week_6/) performs transaction/customer analysis and demonstrates two ways to maintain a changing customer master table.

**Approach:** load the CSV inputs as temporary views and use SparkSQL for aggregate queries. SCD Type I overwrites changed customer attributes without preserving the old values; SCD Type II expires the old record and inserts a dated current record, retaining history.

**Contents**

- [`scd_sparksql.py`](./week_6/scd_sparksql.py) — SparkSQL aggregations and SCD Type I/II logic.
- [`input/customer_master.csv`](./week_6/input/customer_master.csv), [`input/customer_updates.csv`](./week_6/input/customer_updates.csv), and [`input/transactions.csv`](./week_6/input/transactions.csv) — Source tables.
- [`top5_customers.csv`](./week_6/top5_customers.csv), [`customers_per_city.csv`](./week_6/customers_per_city.csv), and [`avg_transaction_value.csv`](./week_6/avg_transaction_value.csv) — Aggregation results.
- [`scd_type1_customer_master.csv`](./week_6/scd_type1_customer_master.csv) and [`scd_type2_customer_master.csv`](./week_6/scd_type2_customer_master.csv) — Updated customer tables.
- [`Screenshot 2026-11-18 132820.png`](./week_6/Screenshot%202026-11-18%20132820.png) — Assignment evidence.
- [`README.md`](./week_6/README.md) — SQL logic, setup, and outputs.

## Week 7 — Pub/Sub fan-out workflow

[`week_7/`](./week_7/) processes each uploaded text file independently in three environments: a Cloud Function, a Compute Engine VM, and a local subscriber.

**Approach:** a Cloud Storage upload triggers a publisher function, which sends file metadata to Pub/Sub. Each subscriber has its own subscription, reads the source file, finds all longest lines, and writes a separately named result. The publisher only handles the input prefix, so generated results do not start a trigger loop.

**Contents**

- [`publisher_function.py`](./week_7/publisher_function.py) — Publishes upload metadata to Pub/Sub.
- [`subscriber_function.py`](./week_7/subscriber_function.py) — Cloud Function subscriber.
- [`vm_subscriber.py`](./week_7/vm_subscriber.py) — VM subscriber.
- [`local_subscriber.py`](./week_7/local_subscriber.py) — Local-machine subscriber.
- [`sample.txt_cf_output.txt`](./week_7/sample.txt_cf_output.txt), [`sample.txt_vm_output.txt`](./week_7/sample.txt_vm_output.txt), and [`sample.txt_local_output.txt`](./week_7/sample.txt_local_output.txt) — Results from each subscriber.
- [`README.md`](./week_7/README.md) — Architecture, resources, permissions, and run instructions.

## Week 8 — Kafka and Structured Streaming

[`week_8/`](./week_8/) builds a streaming pipeline with two producers, a Kafka broker, and a Spark Structured Streaming consumer.

**Approach:** producers read rows from a CSV in Cloud Storage and publish JSON messages to a Kafka topic. The Dataproc consumer reads the topic, uses message timestamps and a watermark, and reports counts per producer and in total for 10-second windows, updated every 5 seconds.

**Contents**

- [`producer.py`](./week_8/producer.py) — Reads source records and sends batches to Kafka.
- [`consumer.py`](./week_8/consumer.py) — Kafka source and windowed streaming aggregations.
- [`input_data.csv`](./week_8/input_data.csv) — Producer input data.
- `jars/` — Kafka/Spark connector dependencies used by the Dataproc job.
- [`README.md`](./week_8/README.md) — Architecture, cluster setup, streaming behavior, and cleanup steps.

## Week 9 — Decision-tree training and triggered inference

[`week_9/`](./week_9/) trains an MNIST digit classifier and deploys an event-driven prediction workflow.

**Approach:** a Dataproc PySpark job loads MNIST in LibSVM format, builds a decision-tree pipeline, and uses three-fold `CrossValidator` over a small hyperparameter grid. It retrains with the best parameters, evaluates and saves the model. A Cloud Function watches the test-file prefix and submits a Dataproc inference job for each eligible CSV upload; predictions are saved under a file-specific output path.

**Contents**

- [`code/train_cv.py`](./week_9/code/train_cv.py) — Model training, cross-validation, evaluation, and model/report output.
- [`code/predict.py`](./week_9/code/predict.py) — Loads the saved model and predicts on an uploaded test CSV.
- [`gcf/main.py`](./week_9/gcf/main.py) and [`gcf/requirements.txt`](./week_9/gcf/requirements.txt) — Trigger function and its dependencies.
- [`input/test_10rows.csv`](./week_9/input/test_10rows.csv) — Small inference test file.
- `output/cv_report.txt` — Cross-validation scores and selected parameters.
- `output/model/` — Saved Spark ML pipeline model.
- `output/predictions/` — Results from manual and function-triggered inference.
- [`Screenshot 2026-12-06 154412.png`](./week_9/Screenshot%202026-12-06%20154412.png) — Assignment evidence.
- [`README.md`](./week_9/README.md) — Full architecture, training and inference steps, and results.

## Suggested reading order

1. Use the folder overview above to choose an assignment.
2. Read that week's README for the full context and cloud setup.
3. Follow the main source file(s) to see how the approach is implemented.
4. Compare the output files and documented results.

## Cloud usage notes

- Resource names and paths in the weekly READMEs describe the assignment setup; use your own values when reproducing it.
- Cloud Storage, Cloud Functions, Pub/Sub, Compute Engine, and Dataproc can incur charges. Follow each assignment's cleanup instructions after testing.
- Cloud scripts require the dependencies, credentials, and permissions described in their weekly README.
