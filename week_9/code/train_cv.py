from pyspark.sql import SparkSession
from pyspark.ml import Pipeline
from pyspark.ml.classification import DecisionTreeClassifier
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder

BUCKET = "gs://ayan-week9-bucket-1234"

spark = SparkSession.builder.appName("week9-dt-crossvalidator").getOrCreate()

# 1. Load MNIST (LibSVM format, 780 pixel features, labels 0-9)
train = (spark.read.format("libsvm").option("numFeatures", "780")
         .load(f"{BUCKET}/data/mnist_train.txt").cache())
test = (spark.read.format("libsvm").option("numFeatures", "780")
        .load(f"{BUCKET}/data/mnist_test.txt").cache())
print("Train rows:", train.count(), "Test rows:", test.count())

# 2. Pipeline + parameter grid + CrossValidator
dt = DecisionTreeClassifier(labelCol="label", featuresCol="features", seed=42)
pipeline = Pipeline(stages=[dt])

grid = (ParamGridBuilder()
        .addGrid(dt.maxDepth, [2, 5, 10])
        .addGrid(dt.maxBins, [2, 32])
        .build())

evaluator = MulticlassClassificationEvaluator(
    labelCol="label", predictionCol="prediction", metricName="accuracy")

cv = CrossValidator(estimator=pipeline, estimatorParamMaps=grid,
                    evaluator=evaluator, numFolds=3, parallelism=2, seed=42)
cv_model = cv.fit(train)

# 3. Report every combination and pick the best
report = ["CrossValidator results (3-fold average accuracy):"]
for params, acc in zip(grid, cv_model.avgMetrics):
    report.append(f"maxDepth={params[dt.maxDepth]}, maxBins={params[dt.maxBins]} -> {acc:.4f}")
best_i = max(range(len(grid)), key=lambda i: cv_model.avgMetrics[i])
best_depth = grid[best_i][dt.maxDepth]
best_bins = grid[best_i][dt.maxBins]
report.append(f"BEST: maxDepth={best_depth}, maxBins={best_bins}, "
              f"cv accuracy={cv_model.avgMetrics[best_i]:.4f}")

# 4. Retrain a fresh Decision Tree with the best hyperparameters on the full train set
final_dt = DecisionTreeClassifier(labelCol="label", featuresCol="features",
                                  maxDepth=best_depth, maxBins=best_bins, seed=42)
final_model = Pipeline(stages=[final_dt]).fit(train)
test_acc = evaluator.evaluate(final_model.transform(test))
report.append(f"Final model test accuracy: {test_acc:.4f}")

# 5. Save the model and the report to GCS
model_path = f"{BUCKET}/model/decision_tree_mnist"
final_model.write().overwrite().save(model_path)
report.append(f"Model saved to: {model_path}")

for line in report:
    print(line)
spark.sparkContext.parallelize(report, 1).saveAsTextFile(f"{BUCKET}/results/cv_report")
spark.stop()
