from pyspark.sql import SparkSession
from pyspark.sql.functions import col, window, from_json, count
from pyspark.sql.types import StructType, StructField, StringType

BOOTSTRAP = "10.128.0.16:9092"
TOPIC = "stream-topic"
CKPT = "hdfs:///tmp/week8_ckpt"

spark = SparkSession.builder.appName("Week8Consumer").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("producer_id", StringType()),
    StructField("id", StringType()),
    StructField("user", StringType()),
    StructField("amount", StringType()),
])

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", BOOTSTRAP)
       .option("subscribe", TOPIC)
       .option("startingOffsets", "latest")
       .load())

df = (raw.select(col("timestamp"), from_json(col("value").cast("string"), schema).alias("d"))
         .select("timestamp", "d.*")
         .withWatermark("timestamp", "10 seconds"))

by_producer = (df.groupBy(window("timestamp", "10 seconds", "5 seconds"), "producer_id")
                 .agg(count("*").alias("rows_last_10s"))
                 .writeStream.outputMode("update").format("console")
                 .option("truncate", "false")
                 .option("checkpointLocation", CKPT + "/by_producer")
                 .trigger(processingTime="5 seconds").start())

total = (df.groupBy(window("timestamp", "10 seconds", "5 seconds"))
           .agg(count("*").alias("total_rows_last_10s"))
           .writeStream.outputMode("update").format("console")
           .option("truncate", "false")
           .option("checkpointLocation", CKPT + "/total")
           .trigger(processingTime="5 seconds").start())

spark.streams.awaitAnyTermination()
