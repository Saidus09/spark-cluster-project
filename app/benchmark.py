"""Measure the five queries on one or two active Spark workers."""
import argparse
import csv
import json
import subprocess
from pathlib import Path
from statistics import median
from time import perf_counter

from analyze import CLEAN_URL, RESULTS, create_spark, daily_trip_counts, queries


def measured_hosts(event_log):
    stages = set()
    hosts_by_stage = {}
    with event_log.open() as stream:
        for line in stream:
            event = json.loads(line)
            if event["Event"] == "SparkListenerJobStart":
                properties = event.get("Properties") or {}
                if properties.get("spark.jobGroup.id") == "timed-queries":
                    stages.update(event["Stage IDs"])
            elif event["Event"] == "SparkListenerTaskEnd":
                if event["Task End Reason"]["Reason"] == "Success":
                    hosts_by_stage.setdefault(event["Stage ID"], set()).add(event["Task Info"]["Host"])
    return sorted({host for stage in stages for host in hosts_by_stage.get(stage, ())})


def measure(worker_count, trial_path, daily_path):
    spark = create_spark(max_cores=worker_count)
    sc = spark.sparkContext
    sc.setLogLevel("WARN")
    app_id = sc.applicationId
    try:
        trips = spark.read.parquet(CLEAN_URL)
        queries(trips)
        sc.setJobGroup("timed-queries", "Measure the five taxi queries")
        start = perf_counter()
        answers = queries(trips)
        elapsed = perf_counter() - start
        sc.setLocalProperty("spark.jobGroup.id", None)
        if daily_path:
            with daily_path.open("w", newline="") as stream:
                writer = csv.writer(stream, lineterminator="\n")
                writer.writerow(("pickup_date", "trip_count"))
                for row in daily_trip_counts(trips).orderBy("pickup_date").collect():
                    writer.writerow((row.pickup_date, row["count"]))
    finally:
        spark.stop()

    hosts = measured_hosts(RESULTS / "events" / app_id)
    if len(hosts) != worker_count:
        raise RuntimeError(f"Expected {worker_count} active worker(s), observed {hosts}")
    for key in ("mean_distance", "distance_stddev_population"):
        answers[key] = round(answers[key], 8)
    trial = {
        "workers": worker_count, "seconds": round(elapsed, 6), "application_id": app_id,
        "worker_hosts": hosts, "answers": answers,
    }
    trial_path.write_text(json.dumps(trial, default=str) + "\n")


def run():
    work = RESULTS / "tmp"
    work.mkdir(parents=True, exist_ok=True)
    (RESULTS / "events").mkdir(exist_ok=True)
    trials = []
    baseline = None
    for index, count in enumerate((1, 2, 2, 1, 1, 2), 1):
        output = work / f"benchmark-{index}.json"
        command = [
            "spark-submit", "--driver-memory", "1g", str(Path(__file__).resolve()),
            "--trial", str(output), "--workers", str(count),
        ]
        if index == 6:
            command.extend(("--daily", str(work / "daily_trips.csv")))
        subprocess.run(command, check=True)
        trial = json.loads(output.read_text())
        answers = trial.pop("answers")
        if baseline is None:
            baseline = answers
        if answers != baseline:
            raise RuntimeError("The queries returned different answers across runs")
        trials.append(trial)
        print(f"Trial {index}, {count} worker(s): {trial['seconds']:.3f} s", flush=True)

    medians = {
        str(count): median(row["seconds"] for row in trials if row["workers"] == count)
        for count in (1, 2)
    }
    report = {
        "input": CLEAN_URL, "warmup_per_application": 1, "trials": trials,
        "median_seconds": medians, "speedup": medians["1"] / medians["2"],
        "same_answers_in_all_trials": True,
    }
    (work / "benchmark.json").write_text(json.dumps(report, indent=2) + "\n")
    (work / "daily_trips.csv").replace(RESULTS / "daily_trips.csv")
    (work / "benchmark.json").replace(RESULTS / "benchmark.json")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trial", type=Path)
    parser.add_argument("--workers", type=int, choices=(1, 2))
    parser.add_argument("--daily", type=Path)
    args = parser.parse_args()
    if args.trial:
        if not args.workers:
            parser.error("--trial requires --workers")
        measure(args.workers, args.trial, args.daily)
    else:
        run()
