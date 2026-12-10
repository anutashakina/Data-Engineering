from pyspark import StorageLevel
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import HashingTF, IDF, RegexTokenizer
from pyspark.sql import functions as F

from .processing import variant_condition


def evaluate(bronze, as_of):
    examples = bronze.select(
        F.date_trunc("month", F.expr("try_cast(published_at as date)")).cast("date").alias("month"),
        F.regexp_replace(F.coalesce("description", F.lit("")), "<[^>]*>", " ").alias("text"),
        F.when(variant_condition(), 1.0).otherwise(0.0).alias("label"),
    ).where(F.col("month").isNotNull() & (F.col("month") <= F.lit(as_of)))
    months = [row.month for row in examples.select("month").distinct().orderBy(F.desc("month")).take(3)]
    if len(months) != 3:
        raise ValueError("Для временного разбиения нужно не меньше трёх месяцев")
    test_start = months[1]
    train = examples.where(F.col("month") < test_start).persist(StorageLevel.DISK_ONLY)
    test = examples.where(F.col("month") >= test_start)
    try:
        train_counts = {int(row.label): row["count"] for row in train.groupBy("label").count().collect()}
        weight = train_counts[0] / train_counts[1]
        weighted = train.withColumn("weight", F.when(F.col("label") == 1, weight).otherwise(1.0))
        pipeline = Pipeline(stages=[
            RegexTokenizer(inputCol="text", outputCol="words", pattern=r"[^\p{L}\p{N}+#]+", minTokenLength=1),
            HashingTF(inputCol="words", outputCol="tf", numFeatures=32768, binary=True),
            IDF(inputCol="tf", outputCol="features"),
            LogisticRegression(weightCol="weight", maxIter=30, regParam=0.01),
        ])
        predictions = pipeline.fit(weighted).transform(test).select(
            "month", "label", "prediction", "rawPrediction",
        ).persist(StorageLevel.MEMORY_AND_DISK)
        try:
            confusion = {(int(row.label), int(row.prediction)): row["count"]
                         for row in predictions.groupBy("label", "prediction").count().collect()}
            tp, fp, fn, tn = (confusion.get(pair, 0) for pair in ((1, 1), (0, 1), (1, 0), (0, 0)))
            precision = tp / (tp + fp) if tp + fp else 0.0
            recall = tp / (tp + fn) if tp + fn else 0.0
            return {
                "training_rows": sum(train_counts.values()),
                "training_positive": train_counts[1],
                "training_months": [row.month.isoformat()
                                    for row in train.select("month").distinct().orderBy("month").collect()],
                "test_months": [month.isoformat() for month in reversed(months[:2])],
                "test_rows": tp + fp + fn + tn,
                "test_positive": tp + fn,
                "positive_weight": weight,
                "precision": precision,
                "recall": recall,
                "f1": 2 * precision * recall / (precision + recall) if precision + recall else 0.0,
                "pr_auc": BinaryClassificationEvaluator(metricName="areaUnderPR").evaluate(predictions),
                "roc_auc": BinaryClassificationEvaluator(metricName="areaUnderROC").evaluate(predictions),
                "confusion": {"tp": tp, "fp": fp, "fn": fn, "tn": tn},
            }
        finally:
            predictions.unpersist()
    finally:
        train.unpersist()
