import io
import urllib.request
import zipfile

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StructField, StructType

from mushroom import config as C
from mushroom.common import clean_features, get_spark, normalize_columns

DATA_URL = "https://archive.ics.uci.edu/static/public/848/secondary+mushroom+dataset.zip"


def download() -> None:
    """Pobiera ZIP z UCI (w środku jest drugi ZIP) i wyciąga z niego CSV do data/raw."""
    C.RAW_DIR.mkdir(parents=True, exist_ok=True)
    with urllib.request.urlopen(DATA_URL, timeout=60) as response:
        outer_zip = zipfile.ZipFile(io.BytesIO(response.read()))
    inner_bytes = outer_zip.read("MushroomDataset.zip")
    inner_zip = zipfile.ZipFile(io.BytesIO(inner_bytes))
    csv_bytes = inner_zip.read("MushroomDataset/secondary_data.csv")
    C.DATASET_CSV.write_bytes(csv_bytes)
    print(f"downloaded {C.DATASET_CSV}")


def add_row_id(pair: tuple) -> tuple:
    """Zamienia parę (wiersz, numer) z zipWithIndex na jedną krotkę z numerem na końcu."""
    row, row_id = pair
    return tuple(row) + (row_id,)


def read_dataset(spark: SparkSession) -> DataFrame:
    """Wczytuje CSV i dopisuje każdemu wierszowi numer gatunku.
    W pliku gatunki idą po kolei, po ROWS_PER_SPECIES wierszy każdy."""
    raw = spark.read.option("header", True).option("sep", ";").csv(str(C.DATASET_CSV))
    df = normalize_columns(raw)

    rows_with_id = df.rdd.zipWithIndex().map(add_row_id)
    schema = StructType(df.schema.fields + [StructField("row_id", LongType())])
    df = spark.createDataFrame(rows_with_id, schema)

    species_id = (F.col("row_id") / C.ROWS_PER_SPECIES).cast("int")
    return df.withColumn("species_id", species_id)


def build_clean(raw: DataFrame) -> DataFrame:
    """Czyści cechy, dodaje label (1 = trujący) i usuwa identyczne grzyby w obrębie gatunku."""
    df = clean_features(raw)
    is_poisonous = (F.col("class") == "p").cast("double")
    df = df.withColumn("label", is_poisonous)
    df = df.dropDuplicates(["species_id"] + C.FEATURES)
    return df.select(["species_id", "class", "label"] + C.FEATURES)


def run() -> None:
    if not C.DATASET_CSV.exists():
        download()
    spark = get_spark("mushroom-etl")
    clean = build_clean(read_dataset(spark))
    clean.write.mode("overwrite").partitionBy("class").parquet(str(C.MUSHROOMS_PARQUET))
    print(f"saved {clean.count()} rows to {C.MUSHROOMS_PARQUET}")
    spark.stop()


if __name__ == "__main__":
    run()
