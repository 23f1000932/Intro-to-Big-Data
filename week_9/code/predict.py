import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.ml import PipelineModel
from pyspark.ml.feature import VectorAssembler

model_path, csv_path = sys.argv[1], sys.argv[2]
bucket = csv_path.split("/")[2]
name = csv_path.split("/")[-1].rsplit(".", 1)[0]

spark = SparkSession.builder.appName("week9-dt-inference").getOrCreate()

df = spark.read.csv(csv_path, header=False, inferSchema=True)
feature_cols = df.columns[1:]            # _c1 ... _c780 are the pixels
data = VectorAssembler(inputCols=feature_cols, outputCol="features").transform(df)

model = PipelineModel.load(model_path)
preds = (model.transform(data)
         .select(col("_c0").alias("true_label"), col("prediction")))

print("Model path:", model_path)
print("Test file:", csv_path)
print("PREDICTIONS:")
for r in preds.collect():
    print(f"true={int(r['true_label'])}  predicted={int(r['prediction'])}")

out = f"gs://{bucket}/predictions/{name}"
preds.coalesce(1).write.mode("overwrite").option("header", True).csv(out)
print("Predictions written to:", out)
spark.stop()
