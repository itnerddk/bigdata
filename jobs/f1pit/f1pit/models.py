"""Model inputs and scoring, shared by training and stream job 2."""
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.feature import Interaction, OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.ml.regression import LinearRegression
from pyspark.sql import functions as F

from f1pit import strategy
from f1pit.race_state import TELEMETRY_FEATURES

MISSING = -999.0  # trees can split a sentinel off

# Never pit_in or pit_out: those are the answer.
TIMING_FEATURES = (
    "tyre_life", "stint_laps", "stops", "position", "laps_remaining", "race_progress",
    "two_compounds", "safety_car", "vsc", "rainfall", "track_temp", "air_temp",
    "gap_ahead_s", "gap_behind_s", "degradation_s_per_lap", "degradation_vs_field",
    "pace_delta_s", "pit_loss_s", "rejoin_position",
)
FEATURE_SETS = {"timing": TIMING_FEATURES, "telemetry": TIMING_FEATURES + TELEMETRY_FEATURES}


def classifier_input(df):
    for name in FEATURE_SETS["telemetry"]:
        df = df.withColumn(f"x_{name}", F.coalesce(F.col(name).cast("double"), F.lit(MISSING)))
    return df


def classifier_pipeline(feature_set):
    return Pipeline(stages=[
        StringIndexer(inputCol="compound", outputCol="compound_index", handleInvalid="keep"),
        VectorAssembler(
            inputCols=["compound_index"] + [f"x_{name}" for name in FEATURE_SETS[feature_set]],
            outputCol="features",
        ),
        GBTClassifier(
            labelCol="label", featuresCol="features",
            maxIter=80, maxDepth=5, stepSize=0.1, subsamplingRate=0.8, seed=42,
        ),
    ])


def degradation_input(df):
    temperature = F.coalesce((F.col("track_temp") - 35) / 10, F.lit(0.0))
    return df.withColumn("temp_scaled", temperature).withColumn("one", F.lit(1.0))


def degradation_pipeline():
    """loss = laps since stint start * rate(compound, circuit, track temperature).

    Linear, not the GBT in Architecture.md 4.9: the window calculation needs a rate per lap
    and has to extrapolate past the longest stints seen, which trees can't do.
    """
    return Pipeline(stages=[
        StringIndexer(
            inputCols=["compound", "circuit"],
            outputCols=["compound_index", "circuit_index"],
            handleInvalid="keep",
        ),
        OneHotEncoder(
            inputCols=["compound_index", "circuit_index"],
            outputCols=["compound_vec", "circuit_vec"],
        ),
        VectorAssembler(
            inputCols=["one", "compound_vec", "circuit_vec", "temp_scaled"],
            outputCol="rate_terms",
        ),
        Interaction(inputCols=["laps_since_start", "rate_terms"], outputCol="features"),
        LinearRegression(
            labelCol="loss_s", featuresCol="features",
            fitIntercept=False, regParam=0.01, standardization=False,
        ),
    ])


class Bundle:
    """One model version, as saved by batch/train.py."""

    def __init__(self, spark, path):
        self.classifier = PipelineModel.load(f"{path}/classifier")
        self.degradation = PipelineModel.load(f"{path}/degradation")
        info = spark.read.json(f"{path}/info").first()
        self.version = info["version"]
        self.threshold = info["threshold"]
        self.profiles = {
            r["circuit"]: {"race_laps": r["race_laps"], "pit_loss_s": r["pit_loss_s"]}
            for r in spark.read.parquet(f"{path}/track_profile").collect()
        }
        self.stint_lengths = {}
        for r in spark.read.parquet(f"{path}/stint_baseline").collect():
            self.stint_lengths.setdefault(r["circuit"], {})[r["compound"]] = r["median_laps"]

    def score(self, features):
        base = features.columns

        scored = self.classifier.transform(classifier_input(features)).select(
            *base, vector_to_array("probability")[1].alias("pit_prob_k")
        )
        # predicting the loss one lap after the stint start gives the rate per lap
        scored = self.degradation.transform(
            degradation_input(scored).withColumn("laps_since_start", F.lit(1.0))
        ).select(*base, "pit_prob_k", F.col("prediction").alias("model_rate"))

        threshold, lengths = self.threshold, self.stint_lengths

        def decide(row, probability, rate):
            values = row.asDict()
            if values.get("kind", "features") != "features":
                return None  # an alert row in job 2's stream
            merged = {**lengths.get("*", {}), **lengths.get(values["circuit"], {})}
            return strategy.recommend(values, probability, rate, threshold, merged)

        decide_udf = F.udf(decide, strategy.OUTPUT_SCHEMA)
        return scored.withColumn(
            "decision", decide_udf(F.struct(*base), "pit_prob_k", "model_rate")
        ).withColumn("model_version", F.lit(self.version))
