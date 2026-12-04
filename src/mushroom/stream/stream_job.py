import os

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from mushroom import config as C
from mushroom.common import clean_features, get_spark

SCHEMA = StructType(
    [StructField("event_id", StringType()), StructField("true_class", StringType())]
    + [StructField(c, DoubleType()) for c in C.NUMERIC_FEATURES]
    + [StructField(c, StringType()) for c in C.CATEGORICAL_FEATURES]
)


def score(kafka_df: DataFrame, model: PipelineModel) -> DataFrame:
    """Rozpakowuje JSON-y z Kafki, przepuszcza je przez model i dokłada p_poison oraz decyzję."""
    json_text = F.col("value").cast("string")
    parsed = kafka_df.select(F.from_json(json_text, SCHEMA).alias("event"), "timestamp")
    events = parsed.select("event.*", "timestamp")

    pred = model.transform(clean_features(events))

    p_poison = vector_to_array("probability")[1]
    pred = pred.withColumn("p_poison", F.round(p_poison, 3))

    is_risky = F.col("p_poison") >= C.SAFETY_THRESHOLD
    decision = F.when(is_risky, "NIE_JESC").otherwise("PRAWDOPODOBNIE_JADALNY")
    pred = pred.withColumn("decision", decision)

    return pred.select("event_id", "timestamp", "true_class", "p_poison", "decision", *C.FEATURES)


def run() -> None:
    """Czyta zgłoszenia z Kafki, ocenia je i odsyła wyniki do Kafki.
    Do tego co minutę wypisuje w konsoli, ile było jakich decyzji."""
    spark = get_spark("mushroom-streaming", with_kafka=True)
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
    model = PipelineModel.load(str(C.BEST_MODEL_DIR))

    observations = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", C.TOPIC_OBSERVATIONS)
        .option("failOnDataLoss", "false")
        .load()
    )
    predictions = score(observations, model)

    as_json = F.to_json(F.struct(*predictions.columns))
    kafka_messages = predictions.select(F.col("event_id").alias("key"), as_json.alias("value"))
    (
        kafka_messages.writeStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("topic", C.TOPIC_PREDICTIONS)
        .option("checkpointLocation", str(C.CHECKPOINT_DIR / "predictions"))
        .start()
    )

    counts_per_minute = (
        predictions.withWatermark("timestamp", "1 minute")
        .groupBy(F.window("timestamp", "1 minute"), "decision")
        .count()
    )
    (
        counts_per_minute.writeStream.format("console")
        .outputMode("update")
        .option("truncate", False)
        .start()
    )
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    run()
