import json
import math

from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.fpm import FPGrowth
from pyspark.ml.stat import ChiSquareTest
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from mushroom import config as C
from mushroom.common import get_spark

IDX = [f"{c}_idx" for c in C.CATEGORICAL_FEATURES]


def chi_square(df: DataFrame) -> list:
    indexer = StringIndexer(inputCols=C.CATEGORICAL_FEATURES, outputCols=IDX)
    assembler = VectorAssembler(inputCols=IDX, outputCol="cat_vec")
    pipeline = Pipeline(stages=[indexer, assembler])
    vectors = pipeline.fit(df).transform(df)

    test = ChiSquareTest.test(vectors, "cat_vec", "label").first()
    n = df.count()
    rows = []
    for i, c in enumerate(C.CATEGORICAL_FEATURES):
        chi2 = float(test.statistics[i])
        rows.append({
            "feature": c,
            "chi2": round(chi2, 1),
            "p_value": float(test.pValues[i]),
            "cramers_v": round(math.sqrt(chi2 / n), 3),
        })
    rows.sort(key=lambda r: r["cramers_v"], reverse=True)
    return rows


def to_baskets(df: DataFrame) -> DataFrame:
    items = [F.concat(F.lit(f"{c}="), F.col(c)) for c in C.CATEGORICAL_FEATURES]
    items.append(F.concat(F.lit("class="), F.col("class")))
    return df.select(F.array(*items).alias("items"))


def top_rules(rules: DataFrame, cls: str, n: int = 10) -> list:
    candidates = (
        rules.filter(F.col("consequent")[0] == f"class={cls}")
        .orderBy(F.desc("confidence"), F.size("antecedent"), F.desc("support"))
        .limit(300)
        .collect()
    )
    kept = []
    for rule in candidates:
        if len(kept) == n:
            break
        is_redundant = any(set(k["antecedent"]) <= set(rule["antecedent"]) for k in kept)
        if not is_redundant:
            kept.append(rule)

    result = []
    for rule in kept:
        result.append({
            "antecedent": sorted(rule["antecedent"]),
            "confidence": round(rule["confidence"], 3),
            "support": round(rule["support"], 3),
            "lift": round(rule["lift"], 3),
        })
    return result


def association_rules(df: DataFrame) -> dict:
    baskets = to_baskets(df)
    fp_model = FPGrowth(itemsCol="items", minSupport=0.03, minConfidence=0.9).fit(baskets)

    is_short = F.size("antecedent") <= 3
    predicts_class = F.col("consequent")[0].startswith("class=")
    rules = fp_model.associationRules.filter(is_short & predicts_class)

    return {"p": top_rules(rules, "p"), "e": top_rules(rules, "e")}


def run() -> None:
    spark = get_spark("mushroom-analysis")
    df = spark.read.parquet(str(C.MUSHROOMS_PARQUET)).cache()
    result = {
        "chi_square": chi_square(df),
        "association_rules": association_rules(df),
    }
    report = json.dumps(result, indent=2, ensure_ascii=False)
    C.ANALYSIS_REPORT.write_text(report, encoding="utf-8")
    print(report)
    spark.stop()


if __name__ == "__main__":
    run()
