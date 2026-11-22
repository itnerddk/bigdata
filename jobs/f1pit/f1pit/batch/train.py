"""Curated -> Models (Architecture.md 3.4): train, pick a threshold, evaluate, save a version."""
import argparse
import json

from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from f1pit import config, lake, models
from f1pit import spark as sparks


def precision_recall(df, predicted):
    actual = F.col("label") == 1
    counts = df.agg(
        F.sum((predicted & actual).cast("int")).alias("tp"),
        F.sum((predicted & ~actual).cast("int")).alias("fp"),
        F.sum((~predicted & actual).cast("int")).alias("fn"),
    ).first()
    tp, fp, fn = (counts[name] or 0 for name in ("tp", "fp", "fn"))
    return {
        "flagged_share": (tp + fp) / max(1, df.count()),
        "precision": tp / (tp + fp) if tp + fp else 0.0,
        "recall": tp / (tp + fn) if tp + fn else 0.0,
    }


def choose_thresholds(scored, min_precision):
    """Picks two thresholds on the validation season, for two different questions.

    evaluation: the highest recall that is at least as precise as the baseline. This is the
      NFR comparison. Recall alone is won by always saying "pit", so precision is held equal.
    action: the best F1, for the advice shown to strategists. At the evaluation threshold
      about half of all laps would be flagged, which nobody can act on.
    """
    buckets = (
        scored.groupBy(F.floor(F.col("p") * 1000).alias("bucket"))
        .agg(F.sum("label").alias("positives"), F.count("*").alias("total"))
        .collect()
    )
    all_positives = sum(row["positives"] for row in buckets)
    evaluation, action, best_f1 = 1.0, 1.0, 0.0
    positives, total = 0, 0
    for row in sorted(buckets, key=lambda r: -r["bucket"]):
        positives += row["positives"]
        total += row["total"]
        if positives / total >= min_precision:
            evaluation = row["bucket"] / 1000
        f1 = 2 * positives / (total + all_positives)
        if f1 > best_f1:
            action, best_f1 = row["bucket"] / 1000, f1
    return evaluation, action


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lake", required=True)
    parser.add_argument("--version", required=True)
    parser.add_argument("--features", choices=sorted(models.FEATURE_SETS), default="timing")
    args = parser.parse_args()

    spark = sparks.session("f1-train")
    out = lake.table_path(args.lake, "models", args.version)
    if lake.exists(spark, out):
        raise SystemExit(f"train: {out} exists, choose a new --version")

    def curated(table):
        return lake.read(spark, args.lake, "curated", table)

    baseline = curated("stint_baseline")
    per_track = baseline.where("circuit <> '*'").withColumnRenamed("median_laps", "track_median")
    overall = baseline.where("circuit = '*'").select(
        "compound", F.col("median_laps").alias("overall_median")
    )
    data = (
        curated("lap_features")
        .where("NOT pitting AND pits_within_k IS NOT NULL")
        .withColumn("label", F.col("pits_within_k").cast("double"))
        .join(F.broadcast(per_track), ["circuit", "compound"], "left")
        .join(F.broadcast(overall), "compound", "left")
        .withColumn("median_stint", F.coalesce("track_median", "overall_median"))
        .withColumn(
            "baseline",
            F.coalesce(
                (F.col("stint_laps") + config.PIT_HORIZON_LAPS >= F.col("median_stint"))
                & (F.col("laps_remaining") > 0),
                F.lit(False),
            ),
        )
    )
    data = models.classifier_input(data).cache()

    def seasons(df, years):
        return df.where(F.col("year").isin(list(years)))

    train, validation, test = (
        seasons(data, years)
        for years in (config.TRAIN_YEARS, config.VALIDATION_YEARS, config.TEST_YEARS)
    )
    for name, part in (("train", train), ("validation", validation), ("test", test)):
        if not part.take(1):
            raise SystemExit(f"train: no {name} data")

    classifier = models.classifier_pipeline(args.features).fit(train)

    def score(df):
        return classifier.transform(df).withColumn("p", vector_to_array("probability")[1]).cache()

    val_scored, test_scored = score(validation), score(test)
    evaluation, action = choose_thresholds(
        val_scored, precision_recall(val_scored, F.col("baseline"))["precision"]
    )
    area = BinaryClassificationEvaluator(
        labelCol="label", rawPredictionCol="p", metricName="areaUnderPR"
    )

    report = {"thresholds": {"evaluation": evaluation, "action": action}}
    for name, df in (("validation", val_scored), ("test", test_scored)):
        report[name] = {
            "laps": df.count(),
            "positive_share": df.agg(F.avg("label")).first()[0],
            "baseline": precision_recall(df, F.col("baseline")),
            "model_at_baseline_precision": precision_recall(df, F.col("p") >= evaluation),
            "model_at_action_threshold": precision_recall(df, F.col("p") >= action),
            "model_auc_pr": area.evaluate(df),
        }

    samples = models.degradation_input(curated("degradation_samples")).cache()
    degradation = models.degradation_pipeline().fit(seasons(samples, config.TRAIN_YEARS))
    errors = degradation.transform(seasons(samples, config.TEST_YEARS)).agg(
        F.avg(F.abs(F.col("prediction") - F.col("loss_s"))).alias("model"),
        F.avg(F.abs("loss_s")).alias("zero"),
    ).first()
    report["degradation_test_mae_s"] = {"model": errors["model"], "no_degradation": errors["zero"]}

    classifier.save(f"{out}/classifier")
    degradation.save(f"{out}/degradation")
    curated("track_profile").coalesce(1).write.parquet(f"{out}/track_profile")
    baseline.coalesce(1).write.parquet(f"{out}/stint_baseline")
    info = [(args.version, float(action), args.features, json.dumps(report))]
    spark.createDataFrame(
        info, "version string, threshold double, features string, report string"
    ).coalesce(1).write.json(f"{out}/info")

    print("REPORT", json.dumps(report, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
