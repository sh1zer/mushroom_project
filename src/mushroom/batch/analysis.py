import json
import math
import time

from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.fpm import FPGrowth
from pyspark.ml.stat import ChiSquareTest
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from mushroom import config as C
from mushroom.common import get_spark

CRAMERS_V_THRESHOLD = 0.1


def chi_square(df: DataFrame, features: list[str]) -> list:
    idx = [f"{c}_idx" for c in features]
    indexer = StringIndexer(inputCols=features, outputCols=idx)
    assembler = VectorAssembler(inputCols=idx, outputCol="cat_vec")
    vec = Pipeline(stages=[indexer, assembler]).fit(df).transform(df)
    res = ChiSquareTest.test(vec, "cat_vec", "label").first()
    n = df.count()
    rows = [
        {
            "feature": c,
            "chi2": round(float(res.statistics[i]), 1),
            "p_value": float(res.pValues[i]),
            "cramers_v": round(math.sqrt(res.statistics[i] / n), 3),
        }
        for i, c in enumerate(features)
    ]
    return sorted(rows, key=lambda r: -r["cramers_v"])


def association_rules(df: DataFrame, features: list[str]) -> dict:
    items = [F.concat(F.lit(f"{c}="), F.col(c)) for c in features] + [F.concat(F.lit("class="), F.col("class"))]
    baskets = df.select(F.array(*items).alias("items"))
    model = FPGrowth(itemsCol="items", minSupport=0.03, minConfidence=0.9).fit(baskets)
    rules = model.associationRules.filter((F.size("antecedent") <= 3) & F.col("consequent")[0].startswith("class="))
    out = {}
    for cls in ("p", "e"):
        candidates = (
            rules.filter(F.col("consequent")[0] == f"class={cls}")
            .orderBy(F.desc("confidence"), F.size("antecedent"), F.desc("support"))
            .limit(300)
            .collect()
        )
        kept = []
        for r in candidates:
            if len(kept) < 10 and not any(set(k["antecedent"]) <= set(r["antecedent"]) for k in kept):
                kept.append(r)
        out[cls] = [
            {
                "antecedent": sorted(r["antecedent"]),
                "confidence": round(r["confidence"], 3),
                "support": round(r["support"], 3),
                "lift": round(r["lift"], 3),
            }
            for r in kept
        ]
    return out


def run() -> None:
    spark = get_spark("mushroom-analysis")
    df = spark.read.parquet(str(C.MUSHROOMS_PARQUET)).cache()
    df.count()

    all_features = list(C.CATEGORICAL_FEATURES)

    t0 = time.perf_counter()
    chi_full = chi_square(df, all_features)
    t_chi_full = round(time.perf_counter() - t0, 3)

    t0 = time.perf_counter()
    rules_full = association_rules(df, all_features)
    t_rules_full = round(time.perf_counter() - t0, 3)

    dropped = [r["feature"] for r in chi_full if r["cramers_v"] < CRAMERS_V_THRESHOLD]
    kept = [c for c in all_features if c not in dropped]

    t0 = time.perf_counter()
    chi_reduced = chi_square(df, kept)
    t_chi_reduced = round(time.perf_counter() - t0, 3)

    t0 = time.perf_counter()
    rules_reduced = association_rules(df, kept)
    t_rules_reduced = round(time.perf_counter() - t0, 3)

    result = {
        "chi_square": chi_full,
        "association_rules": rules_full,
        "timings_sec": {
            "chi_square_full": t_chi_full,
            "association_rules_full": t_rules_full,
            "total_full": round(t_chi_full + t_rules_full, 3),
            "chi_square_reduced": t_chi_reduced,
            "association_rules_reduced": t_rules_reduced,
            "total_reduced": round(t_chi_reduced + t_rules_reduced, 3),
        },
        "feature_reduction": {
            "criteria": f"cramers_v < {CRAMERS_V_THRESHOLD}",
            "dropped_features": dropped,
            "kept_features": kept,
            "chi_square": chi_reduced,
            "association_rules": rules_reduced,
        },
    }
    C.ANALYSIS_REPORT.write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(result, indent=2, ensure_ascii=False))
    spark.stop()


if __name__ == "__main__":
    run()
