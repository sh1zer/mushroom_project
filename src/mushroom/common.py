import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from mushroom.config import CATEGORICAL_FEATURES, MISSING, NUMERIC_FEATURES

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5"


def get_spark(app_name: str, with_kafka: bool = False) -> SparkSession:
    """Tworzy sesję Sparka: z SPARK_MASTER łączy się z klastrem w Dockerze, bez niego liczy lokalnie.
    with_kafka dociąga paczkę do czytania i pisania do Kafki."""
    builder = SparkSession.builder.appName(app_name).config("spark.sql.shuffle.partitions", "8")
    if "SPARK_MASTER" in os.environ:
        builder = builder.master(os.environ["SPARK_MASTER"])
    if with_kafka:
        builder = builder.config("spark.jars.packages", KAFKA_PACKAGE)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def normalize_columns(df: DataFrame) -> DataFrame:
    """Zmienia nazwy kolumn z 'cap-diameter' na 'cap_diameter'."""
    new_names = [c.strip().lower().replace("-", "_") for c in df.columns]
    return df.toDF(*new_names)


def clean_features(df: DataFrame) -> DataFrame:
    """Liczby zamienia na double, a puste kategorie na MISSING, żeby model widział brak jako osobną wartość."""
    for c in NUMERIC_FEATURES:
        df = df.withColumn(c, F.col(c).cast("double"))
    for c in CATEGORICAL_FEATURES:
        value = F.lower(F.trim(F.col(c)))
        is_empty = value.isNull() | (value == "")
        df = df.withColumn(c, F.when(is_empty, MISSING).otherwise(value))
    return df
