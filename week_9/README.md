# Week 9 Graded Assignment 8
## Decision Tree with CrossValidator on Dataproc, and Cloud Function Triggered Inference

**Name:** Ayan Hussain
**Roll number:** 23f1000932
**Programme:** B.S. in Data Science and Applications, IIT Madras

---

## 1. Overview

The assignment starts from a Databricks notebook that trains a Spark MLlib decision tree on the MNIST handwritten digit dataset. That notebook is written in Scala and finds a good tree depth by hand, by training trees of different sizes one after another and comparing their accuracy.

I rebuilt this in PySpark and replaced the manual tuning with Spark's `CrossValidator`, which searches a grid of hyperparameters automatically and picks the best combination by cross-validated accuracy. I then retrained a fresh decision tree with those best hyperparameters and saved the final model to a Google Cloud Storage bucket.

The second half of the assignment is an event-driven inference pipeline. A Google Cloud Function watches the bucket, and whenever a test CSV of about 10 rows is uploaded it submits a PySpark job to Dataproc. That job loads the saved model from Cloud Storage, predicts on the uploaded file, and logs and writes the predictions.

Everything, meaning training, tuning, inference, storage and the trigger, runs on Google Cloud Platform. Nothing was executed locally.

## 2. Architecture

```
                    TRAINING AND TUNING
  MNIST train/test (LibSVM) in gs://<bucket>/data/
                         |
                         v
        Dataproc job: train_cv.py  (CrossValidator, 3 folds)
                         |
                         v
   Best hyperparameters -> retrain on full training set
                         |
                         v
   Saved model:  gs://<bucket>/model/decision_tree_mnist
   CV report:    gs://<bucket>/results/cv_report


                    EVENT-DRIVEN INFERENCE
  Test CSV uploaded to gs://<bucket>/test/
                         |
                         v
        Cloud Storage event (object finalized)
                         |
                         v
        Cloud Function: week9-dataproc-trigger
        (submits a Dataproc job with model path + CSV path)
                         |
                         v
        Dataproc job: predict.py
        (loads saved model from GCS, predicts on the CSV)
                         |
                         v
   Predictions logged, and written to gs://<bucket>/predictions/<file-name>/
```

## 3. GCP Resources Created

| Resource | Details |
|---|---|
| Project | project-2b7136c4-fbc0-4466-b66 |
| Region | us-central1 (all resources kept in one region so the event trigger works and data transfer is fast) |
| Cloud Storage bucket | `ayan-week9-bucket-1234`, Standard class, not public |
| Bucket folders | `data/` (MNIST files), `model/` (saved model), `test/` (upload location that triggers the function), `code/` (inference script), `results/` (CrossValidator report), `predictions/` (inference output) |
| Dataproc cluster | `week9-cluster`, single node, n2-standard-4 master, 50 GB boot disk, image version 2.2 (Spark 3.5) |
| Cloud Function | `week9-dataproc-trigger`, 2nd generation, Python 3.12, event trigger on object finalize in the bucket, 256 MB |
| Service account | The default Compute Engine service account runs the function. It was given Dataproc Editor, Eventarc Event Receiver, Cloud Run Invoker, Storage Object Viewer, Cloud Build Builder and Logs Writer roles. |
| Storage service agent | Granted Pub/Sub Publisher so Cloud Storage can publish the upload event |

The cluster is single node on purpose. 60,000 rows is small enough for one machine, and it keeps the cost low. The Dataproc image version is pinned so the Spark version that saves the model is the same one that loads it later.

## 4. Dataset

The Databricks notebook uses the classic **MNIST** handwritten digit dataset in LibSVM format. Each image is 28 by 28 pixels, flattened into 780 pixel-intensity features, with a label from 0 to 9. Databricks keeps its copy on its own storage, which is not reachable from GCP, so I downloaded the same dataset from the LIBSVM dataset site and uploaded it to my bucket.

| File | Rows | Location |
|---|---|---|
| `mnist_train.txt` | 60,000 | `gs://ayan-week9-bucket-1234/data/` |
| `mnist_test.txt` | 10,000 | `gs://ayan-week9-bucket-1234/data/` |

For the inference test I built a 10-row CSV, `test_10rows.csv`, from the first 10 images of the test set. Each row holds the true digit followed by the 780 pixel values, with no header. The pixel order matches how Spark reads the LibSVM files, which is necessary for correct predictions.

## 5. What I Did and How I Got the Results

**Step 1, storage.** I created the bucket in us-central1 with `data`, `model` and `test` folders. All inputs and outputs of the pipeline live here, because Dataproc nodes are temporary and anything saved on them disappears with the cluster.

**Step 2, data.** From Cloud Shell I downloaded the MNIST training and test files, decompressed them, checked the row counts (60,000 and 10,000), and uploaded them to `data/`.

**Step 3, cluster.** I created the single-node Dataproc cluster in us-central1.

**Step 4, training and tuning.** I wrote `train_cv.py` and submitted it as a PySpark job to the cluster. The script loads the data, builds a pipeline around a `DecisionTreeClassifier`, and runs a `CrossValidator` over a grid of 3 values of `maxDepth` and 2 values of `maxBins`, which is 6 combinations. With 3 folds that is 18 model trainings. It scores each combination by average accuracy across folds, picks the best, retrains a fresh tree on the whole training set with those values, measures accuracy on the held-out test set, and saves the model and a text report to the bucket.

**Step 5, verification.** I checked that the model folder in GCS contained its metadata and data files with `_SUCCESS` markers, and read the saved report.

**Step 6, inference job.** I wrote `predict.py`, which takes the model path and a CSV path as arguments, loads the saved pipeline model, assembles the pixel columns into a feature vector, predicts, prints the predictions, and writes them to `predictions/` in the bucket. I first ran it by hand on Dataproc to confirm it worked on its own before involving the function.

**Step 7 and 8, Cloud Function.** I enabled the required services, granted the roles listed above, wrote `main.py`, and deployed the function with a trigger on the bucket. The function reads the event, ignores anything that is not a `.csv` under `test/`, and otherwise submits the Dataproc job with the saved model path and the uploaded file path.

**Step 9, end-to-end test.** I uploaded `test_10rows.csv` as `test/test_batch1.csv`. The function fired, submitted a new Dataproc job, the job finished, and the predictions appeared in `predictions/test_batch1/`.

## 6. Results

CrossValidator results, 3-fold average accuracy:

| maxDepth | maxBins | CV accuracy |
|---|---|---|
| 2 | 2 | 0.3401 |
| 2 | 32 | 0.3391 |
| 5 | 2 | 0.6696 |
| 5 | 32 | 0.6722 |
| 10 | 2 | **0.8532** |
| 10 | 32 | 0.8494 |

**Best hyperparameters: `maxDepth = 10`, `maxBins = 2`.**
**Final model accuracy on the 10,000-row test set: 0.8760.**

Tree depth is what matters most here. Accuracy rises from about 0.34 at depth 2 to about 0.67 at depth 5 and about 0.85 at depth 10, because shallow trees cannot separate ten digit classes. The `maxBins` setting makes almost no difference on this data, which is expected because the pixel values are close to black and white. The best depth is the largest value in my grid, so a deeper tree might do slightly better, but I kept the grid small to keep the tuning run short.

Inference test on 10 uploaded rows:

| True | 7 | 2 | 1 | 0 | 4 | 1 | 4 | 9 | 5 | 9 |
|---|---|---|---|---|---|---|---|---|---|---|
| Predicted | 7 | 6 | 1 | 0 | 4 | 1 | 9 | 9 | 5 | 9 |

8 of 10 were correct, which is consistent with the 87.6% test accuracy. The two misses (2 predicted as 6, and 4 predicted as 9) are typical decision tree confusions on similar-looking digits.

## 7. What Is in the Code

**`code/train_cv.py`** is the training and tuning job. It reads the LibSVM files with `numFeatures=780`, builds the pipeline and parameter grid, runs `CrossValidator`, prints every combination's score, retrains with the best parameters, evaluates on the test set, and writes the model and report to GCS. I did not use a `StringIndexer`, which the Databricks notebook does, because the labels are already the numbers 0 to 9, and leaving it out keeps the saved model usable on test files that have no label column.

**`code/predict.py`** is the inference job run by the Cloud Function. It takes two arguments, the model path and the CSV path. It derives the output location from the CSV file name, so every upload gets its own predictions folder.

**`gcf/main.py`** is the Cloud Function. It is a CloudEvent handler that filters for CSV files under `test/` and uses the Dataproc job client to submit `predict.py` to the cluster with the two required paths. The filter also stops the job's own output files in `predictions/` from starting new jobs.

**`gcf/requirements.txt`** lists the function's dependencies, `functions-framework` and `google-cloud-dataproc`.

## 8. Folder Structure

```
submission/
├── README.md
├── code/
│   ├── train_cv.py                  PySpark training + CrossValidator tuning
│   └── predict.py                   PySpark inference job (model path + CSV path)
├── gcf/
│   ├── main.py                      Cloud Function source
│   └── requirements.txt             Cloud Function dependencies
├── input/
│   └── test_10rows.csv              10-row test file (label + 780 pixels per row)
└── output/
    ├── cv_report.txt                CrossValidator results and best parameters
    ├── model/
    │   └── decision_tree_mnist/     Saved Spark ML pipeline model
    │       ├── metadata/
    │       └── stages/0_DecisionTreeClassifier_*/ (data/ and metadata/)
    └── predictions/
        ├── test_10rows/             Output of the manual inference run
        └── test_batch1/             Output of the Cloud Function triggered run
```

## 9. How to Reproduce

```bash
# 1. Bucket, data and cluster
gcloud storage buckets create gs://ayan-week9-bucket-1234 --location=us-central1
gcloud storage cp mnist_train.txt mnist_test.txt gs://ayan-week9-bucket-1234/data/
gcloud dataproc clusters create week9-cluster --region=us-central1 --zone=us-central1-a \
  --single-node --master-machine-type=n2-standard-4 --master-boot-disk-size=50GB \
  --image-version=2.2-debian12

# 2. Train, tune and save the model
gcloud dataproc jobs submit pyspark code/train_cv.py --cluster=week9-cluster --region=us-central1

# 3. Upload the inference script and deploy the function
gcloud storage cp code/predict.py gs://ayan-week9-bucket-1234/code/predict.py
gcloud functions deploy week9-dataproc-trigger --gen2 --region=us-central1 \
  --runtime=python312 --source=gcf --entry-point=trigger_dataproc \
  --trigger-location=us-central1 \
  --trigger-event-filters="type=google.cloud.storage.object.v1.finalized" \
  --trigger-event-filters="bucket=ayan-week9-bucket-1234" \
  --service-account="<PROJECT_NUMBER>-compute@developer.gserviceaccount.com"

# 4. Trigger inference by uploading a test CSV
gcloud storage cp input/test_10rows.csv gs://ayan-week9-bucket-1234/test/test_batch1.csv
gcloud storage cat gs://ayan-week9-bucket-1234/predictions/test_batch1/part-*.csv
```

## 10. Conclusion

The Databricks decision tree notebook has been converted to PySpark and its manual depth search replaced with `CrossValidator`, which found `maxDepth=10` and `maxBins=2` as the best parameters with a test accuracy of 87.6%. The final model is stored in Cloud Storage, and a Cloud Function turns any CSV uploaded to `test/` into a Dataproc inference job that loads that same model and produces predictions. The full pipeline was demonstrated end to end on Google Cloud Platform.
