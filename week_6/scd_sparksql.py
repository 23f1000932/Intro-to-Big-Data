from pyspark.sql import SparkSession

# Only SparkSQL is used for all logic. Python is just the wrapper that runs the SQL strings.
spark = SparkSession.builder.appName("Week6_SparkSQL_SCD").getOrCreate()

BUCKET = "gs://ayan-week6-bucket-1234"
IN = f"{BUCKET}/input"
OUT = f"{BUCKET}/output"


def run(title, sql):
    """Run a SQL statement and print its result in the driver logs."""
    print(f"\n===== {title} =====")
    spark.sql(sql).show(100, truncate=False)


def save(view_name, folder):
    """Write a view to GCS as a single CSV file (pure SQL, no DataFrame API)."""
    spark.sql(f"""
        INSERT OVERWRITE DIRECTORY '{OUT}/{folder}'
        USING csv OPTIONS (header 'true')
        SELECT /*+ COALESCE(1) */ * FROM {view_name}
    """)


# ---------------------------------------------------------------
# 1. Load the three CSVs from GCS as SQL views (everything read as string, cast in SQL)
# ---------------------------------------------------------------
for name in ["transactions", "customer_master", "customer_updates"]:
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW {name}_raw
        USING csv OPTIONS (path '{IN}/{name}.csv', header 'true')
    """)

spark.sql("""
    CREATE OR REPLACE TEMPORARY VIEW transactions AS
    SELECT transaction_id, customer_id, transaction_date,
           CAST(transaction_amount AS DOUBLE) AS transaction_amount,
           payment_mode, city
    FROM transactions_raw
""")

spark.sql("""
    CREATE OR REPLACE TEMPORARY VIEW customer_master AS
    SELECT customer_id, customer_name, city, dob, effective_date, expiry_date,
           CAST(current_flag AS INT) AS current_flag
    FROM customer_master_raw
""")

spark.sql("""
    CREATE OR REPLACE TEMPORARY VIEW customer_updates AS
    SELECT customer_id, customer_name, city, dob, change_date
    FROM customer_updates_raw
""")

run("TRANSACTIONS PREVIEW", "SELECT * FROM transactions LIMIT 5")

# ---------------------------------------------------------------
# 2. Aggregation queries
# ---------------------------------------------------------------
spark.sql("""
    CREATE OR REPLACE TEMPORARY VIEW top5_customers AS
    SELECT customer_id, ROUND(SUM(transaction_amount), 2) AS total_transaction_amount
    FROM transactions
    GROUP BY customer_id
    ORDER BY total_transaction_amount DESC
    LIMIT 5
""")
run("TOP 5 CUSTOMERS BY TOTAL TRANSACTION AMOUNT", "SELECT * FROM top5_customers")
save("top5_customers", "top5_customers")

spark.sql("""
    CREATE OR REPLACE TEMPORARY VIEW customers_per_city AS
    SELECT city, COUNT(DISTINCT customer_id) AS num_customers
    FROM customer_master
    WHERE current_flag = 1
    GROUP BY city
    ORDER BY num_customers DESC, city
""")
run("NUMBER OF CUSTOMERS PER CITY (customer master)", "SELECT * FROM customers_per_city")
save("customers_per_city", "customers_per_city")

spark.sql("""
    CREATE OR REPLACE TEMPORARY VIEW avg_transaction_value AS
    SELECT ROUND(AVG(transaction_amount), 2) AS avg_transaction_value
    FROM transactions
""")
run("AVERAGE TRANSACTION VALUE", "SELECT * FROM avg_transaction_value")
save("avg_transaction_value", "avg_transaction_value")

# ---------------------------------------------------------------
# 3. SCD Type I (overwrite old values, no history)
# ---------------------------------------------------------------
run("CUSTOMER MASTER - BEFORE SCD TYPE I",
    "SELECT * FROM customer_master ORDER BY customer_id")
run("CUSTOMER UPDATES", "SELECT * FROM customer_updates ORDER BY customer_id")

spark.sql("""
    CREATE OR REPLACE TEMPORARY VIEW scd1_result AS
    -- customers with no update stay as they are
    SELECT m.* FROM customer_master m
    LEFT ANTI JOIN customer_updates u ON m.customer_id = u.customer_id
    UNION ALL
    -- customers with an update: overwrite name, city, dob with the new values
    SELECT m.customer_id, u.customer_name, u.city, u.dob,
           m.effective_date, m.expiry_date, m.current_flag
    FROM customer_master m
    JOIN customer_updates u ON m.customer_id = u.customer_id
    UNION ALL
    -- brand-new customers (not in master yet) are inserted
    SELECT u.customer_id, u.customer_name, u.city, u.dob,
           u.change_date, CAST(NULL AS STRING), 1
    FROM customer_updates u
    LEFT ANTI JOIN customer_master m ON u.customer_id = m.customer_id
""")
run("CUSTOMER MASTER - AFTER SCD TYPE I",
    "SELECT * FROM scd1_result ORDER BY customer_id")
save("scd1_result", "scd_type1_customer_master")

# ---------------------------------------------------------------
# 4. SCD Type II (keep history: close old row, insert new row)
# ---------------------------------------------------------------
run("CUSTOMER MASTER - BEFORE SCD TYPE II",
    "SELECT * FROM customer_master ORDER BY customer_id")

spark.sql("""
    CREATE OR REPLACE TEMPORARY VIEW scd2_result AS
    -- 1) customers with no update: unchanged
    SELECT m.* FROM customer_master m
    LEFT ANTI JOIN customer_updates u ON m.customer_id = u.customer_id
    UNION ALL
    -- 2) old version of updated customers: close it (expiry_date = change_date, flag = 0)
    SELECT m.customer_id, m.customer_name, m.city, m.dob,
           m.effective_date, u.change_date AS expiry_date, 0 AS current_flag
    FROM customer_master m
    JOIN customer_updates u ON m.customer_id = u.customer_id
    UNION ALL
    -- 3) new version of updated/new customers: open it (effective_date = change_date, flag = 1)
    SELECT u.customer_id, u.customer_name, u.city, u.dob,
           u.change_date AS effective_date, CAST(NULL AS STRING) AS expiry_date, 1 AS current_flag
    FROM customer_updates u
""")
run("CUSTOMER MASTER - AFTER SCD TYPE II (full history)",
    "SELECT * FROM scd2_result ORDER BY customer_id, effective_date")
run("SCD TYPE II - CURRENT ROWS ONLY",
    "SELECT * FROM scd2_result WHERE current_flag = 1 ORDER BY customer_id")
save("scd2_result", "scd_type2_customer_master")

print("\nAll queries finished and results written to", OUT)
spark.stop()
