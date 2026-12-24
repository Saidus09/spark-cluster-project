"""Distributed analysis of NYC taxi trips. Run with spark-submit on the master."""
import argparse
import json
import os
from collections import Counter, defaultdict
from decimal import Decimal
from pathlib import Path
from math import isclose
from statistics import mean as python_mean, pstdev
from time import perf_counter

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DecimalType


DATA_URL = "s3a://data-lake/raw/nyc_taxi_2023.csv"
CLEAN_URL = "s3a://data-lake/cleaned/nyc_taxi_2023_jan_jun"
START_DATE = "2023-01-01"
END_DATE = "2023-07-01"
RESULTS = Path("/results")


def create_spark(max_cores=2):
    return (
        SparkSession.builder.appName("NYC Taxi Distributed Analysis")
        .master("spark://spark-master:7077")
        .config("spark.driver.host", "spark-master")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.cores.max", str(max_cores))
        .config("spark.executor.cores", "1")
        .config("spark.executor.memory", "1g")
        .config("spark.scheduler.minRegisteredResourcesRatio", "1.0")
        .config("spark.scheduler.maxRegisteredResourcesWaitingTime", "60s")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.sql.files.maxPartitionBytes", str(32 * 1024 * 1024))
        .config("spark.sql.session.timeZone", "America/New_York")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.caseSensitive", "true")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_SECRET_KEY"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.fast.upload.buffer", "disk")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", "file:///results/events")
        .config("spark.eventLog.compress", "false")
        .getOrCreate()
    )


def load_and_prepare(spark, input_path, output_path):
    raw = spark.read.option("header", "true").option("mode", "FAILFAST").csv(input_path)
    required = {"tpep_pickup_datetime", "PULocationID", "trip_distance", "total_amount", "payment_type"}
    missing = required.difference(raw.columns)
    if missing:
        raise ValueError(f"Dataset is missing columns: {sorted(missing)}")
    selected = raw.select(
        F.to_date("tpep_pickup_datetime").alias("pickup_date"),
        F.col("PULocationID").cast("int").alias("pickup_zone"),
        F.col("trip_distance").cast("double").alias("distance"),
        F.col("total_amount").cast(DecimalType(18, 2)).alias("amount"),
        F.col("payment_type").cast("int").alias("payment_type"),
    )
    in_period = (F.col("pickup_date") >= START_DATE) & (F.col("pickup_date") < END_DATE)
    valid = (
        (F.col("pickup_zone") > 0)
        & F.col("distance").isNotNull()
        & (~F.isnan("distance"))
        & (F.col("distance") > 0)
        & (F.col("distance") < float("inf"))
        & F.col("amount").isNotNull()
        & F.col("payment_type").isNotNull()
    )
    stats = selected.agg(
        F.count("*").alias("raw_rows"),
        F.count(F.when(in_period, 1)).alias("period_rows"),
        F.count(F.when(in_period & valid, 1)).alias("clean_rows"),
    ).first().asDict()
    if not stats["clean_rows"]:
        raise ValueError("No valid trips remain in the selected period")
    selected.filter(in_period & valid).repartition(16).write.mode("overwrite").parquet(output_path)
    cleaned = spark.read.parquet(output_path)
    actual = cleaned.count()
    if actual != stats["clean_rows"]:
        raise RuntimeError(f"Expected {stats['clean_rows']} clean records, read back {actual}")
    stats["excluded_in_period"] = stats["period_rows"] - stats["clean_rows"]
    stats["raw_partitions"] = raw.rdd.getNumPartitions()
    stats["clean_partitions"] = cleaned.rdd.getNumPartitions()
    return cleaned, stats


def daily_trip_counts(df):
    return df.groupBy("pickup_date").count()


def queries(df):
    """Execute five distributed analytical tasks and return their results."""
    moments = df.agg(
        F.avg("distance").alias("mean"),
        F.stddev_pop("distance").alias("stddev"),
    ).first()
    mean = moments["mean"]
    stddev = moments["stddev"]
    if mean is None:
        raise ValueError("Input must contain at least one valid trip")

    above_mean = (
        df.filter(F.col("distance") > mean)
        .groupBy("pickup_zone").count()
        .orderBy(F.desc("count"), F.asc("pickup_zone"))
        .limit(1).collect()
    )
    highest_amount = (
        df.filter(F.col("amount") > 0)
        .groupBy("pickup_zone").agg(F.sum("amount").alias("positive_amount"))
        .orderBy(F.desc("positive_amount"), F.asc("pickup_zone"))
        .limit(1).collect()
    )
    payment_counts = (
        df.filter(F.col("distance").between(2.0, 5.0))
        .groupBy("payment_type").count()
        .orderBy("payment_type").collect()
    )
    within_three_sigma = df.filter(
        F.abs(F.col("distance") - mean) <= 3 * stddev
    ).count()
    busiest_day = (
        daily_trip_counts(df)
        .orderBy(F.desc("count"), F.asc("pickup_date"))
        .first()
    )
    return {
        "mean_distance": mean,
        "distance_stddev_population": stddev,
        "within_three_sigma_count": within_three_sigma,
        "busiest_day": busiest_day.asDict(),
        "above_mean_top_zone": above_mean[0].asDict() if above_mean else None,
        "highest_positive_total_zone": highest_amount[0].asDict() if highest_amount else None,
        "payment_counts_2_to_5_miles": [row.asDict() for row in payment_counts],
    }


def independent_python_queries(rows):
    distances = [row.distance for row in rows]
    mean = python_mean(distances)
    stddev = pstdev(distances)
    above_mean = Counter(row.pickup_zone for row in rows if row.distance > mean)
    totals = defaultdict(Decimal)
    for row in rows:
        if row.amount > 0:
            totals[row.pickup_zone] += row.amount
    payments = Counter(row.payment_type for row in rows if 2 <= row.distance <= 5)
    daily_counts = Counter(row.pickup_date for row in rows)
    busiest_date, busiest_count = min(daily_counts.items(), key=lambda item: (-item[1], item[0]))

    def winner(values, field):
        if not values:
            return None
        zone, value = min(values.items(), key=lambda item: (-item[1], item[0]))
        return {"pickup_zone": zone, field: value}

    return {
        "mean_distance": mean,
        "distance_stddev_population": stddev,
        "within_three_sigma_count": sum(abs(distance - mean) <= 3 * stddev for distance in distances),
        "busiest_day": {"pickup_date": busiest_date, "count": busiest_count},
        "above_mean_top_zone": winner(above_mean, "count"),
        "highest_positive_total_zone": winner(totals, "positive_amount"),
        "payment_counts_2_to_5_miles": [
            {"payment_type": payment_type, "count": count}
            for payment_type, count in sorted(payments.items())
        ],
    }


def validate_sample(spark, df):
    rows = df.orderBy(F.rand(42)).limit(1000).collect()
    sample = spark.createDataFrame(rows, df.schema)
    expected = independent_python_queries(rows)
    actual = queries(sample)
    for field in ("mean_distance", "distance_stddev_population"):
        if not isclose(expected.pop(field), actual.pop(field), rel_tol=1e-9, abs_tol=1e-9):
            raise AssertionError(f"Control calculation does not match for {field}")
    if expected != actual:
        raise AssertionError(f"Control calculations do not match: {expected} vs {actual}")
    return {"rows": len(rows), "all_five_queries_match": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default=DATA_URL)
    parser.add_argument("--clean-output", default=CLEAN_URL)
    args = parser.parse_args()
    RESULTS.mkdir(exist_ok=True)
    (RESULTS / "events").mkdir(exist_ok=True)
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")
    started = perf_counter()
    try:
        cleaned, stats = load_and_prepare(spark, args.input, args.clean_output)
        start_queries = perf_counter()
        answers = queries(cleaned)
        query_seconds = perf_counter() - start_queries
        validation = validate_sample(spark, cleaned)
        report = {
            "spark_version": spark.version,
            "master": spark.sparkContext.master,
            "application_id": spark.sparkContext.applicationId,
            "input": args.input,
            "clean_output": args.clean_output,
            "period": {"from_inclusive": START_DATE, "to_exclusive": END_DATE},
            "data_quality": stats,
            "answers": answers,
            "validation": validation,
            "analysis_seconds": round(query_seconds, 3),
            "total_seconds": round(perf_counter() - started, 3),
        }
        print(json.dumps(report, ensure_ascii=False, default=str, indent=2))
    finally:
        spark.stop()
    target = RESULTS / "analysis.json"
    temporary = target.with_suffix(".json.tmp")
    temporary.write_text(json.dumps(report, ensure_ascii=False, default=str, indent=2) + "\n")
    temporary.replace(target)


if __name__ == "__main__":
    main()
