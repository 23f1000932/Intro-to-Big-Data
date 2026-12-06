# Week 6 Graded Assignment 5: SparkSQL and SCD on Dataproc

Name: Ayan Hussain (23f1000932)

## What this does

This job runs on a Google Cloud Dataproc cluster and uses only SparkSQL (no PySpark DataFrame API). It reads three CSV files from Google Cloud Storage, runs aggregation queries on the transactions data, and demonstrates Slowly Changing Dimensions (Type I and Type II) on the customer master table. Every result is written back to GCS as CSV. The Python file is only a thin wrapper that creates a Spark session and runs the SQL strings with `spark.sql(...)`.

## GCP setup

- Bucket: `gs://ayan-week6-bucket-1234` (region us-central1)
- Input files in `input/`: `transactions.csv`, `customer_master.csv`, `customer_updates.csv`
- Cluster: `week6-cluster`, a single-node Dataproc cluster in us-central1-a (image 2.2-debian12), created with `gcloud dataproc clusters create`
- Code uploaded to `gs://ayan-week6-bucket-1234/code/scd_sparksql.py`
- Job submitted with:
  `gcloud dataproc jobs submit pyspark gs://ayan-week6-bucket-1234/code/scd_sparksql.py --cluster=week6-cluster --region=us-central1`

## Aggregation queries

The three CSVs are loaded as temporary views. All values are read as strings and cast in SQL where needed (for example, `transaction_amount` is cast to DOUBLE).

1. Top 5 customers by total transaction amount: `SUM(transaction_amount)` grouped by customer, ordered descending, `LIMIT 5`. Result: c003 (150367), c009 (120026), c002 (117238), c001 (110487), c010 (104641).
2. Number of customers per city: `COUNT(DISTINCT customer_id)` grouped by city from the customer master (current rows). Result: Bengaluru 3, Chennai 3, Coimbatore 2, Hyderabad 1, Mumbai 1.
3. Average transaction value: `AVG(transaction_amount)` over all transactions, which is 4963.37.

## SCD Type I (overwrite, no history)

For customers that appear in the updates file, the name, city and dob in the master are overwritten with the new values. Customers without an update stay unchanged, and any brand-new customer would be inserted. The master stays at 10 rows. For example, c002 changes from Hyderabad to Kochi, and the old value is gone.

## SCD Type II (keep history)

For each updated customer, the old row is closed by setting `expiry_date` to the change date (2025-10-23) and `current_flag` to 0. A new row is then inserted with the new values, `effective_date` set to the change date, an empty `expiry_date`, and `current_flag` = 1. Unchanged customers are left alone. The table grows from 10 to 15 rows, and both the old and new version of c002, c007, c008, c009 and c010 are kept.

## Outputs in GCS (`gs://ayan-week6-bucket-1234/output/`)

| Folder | Content |
|---|---|
| `top5_customers` | Top 5 customers by total amount |
| `customers_per_city` | Customer count per city |
| `avg_transaction_value` | Overall average transaction value |
| `scd_type1_customer_master` | Customer master after SCD Type I |
| `scd_type2_customer_master` | Customer master after SCD Type II |

Each folder contains one CSV part file (the result is coalesced to a single file). The before and after tables for both SCD types, and all query outputs, are also printed in the Dataproc driver logs.

## Files in this submission

- `scd_sparksql.py`: the SparkSQL code
- `top5_customers.csv`, `customers_per_city.csv`, `avg_transaction_value.csv`, `scd_type1_customer_master.csv`, `scd_type2_customer_master.csv`: outputs downloaded from GCS
- Screenshot of the Dataproc job details page (status Succeeded, with log output)
- Screencast showing the GCP setup, the SQL logic, and a live run

Note: the rows inside the two SCD CSV files may not be sorted, since sorting happens only in the displayed logs.
