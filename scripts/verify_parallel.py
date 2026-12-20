"""Verify actual concurrent tasks on two distinct worker hosts using Spark's event log."""
import json
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results"


def summarize(event_log):
    stages = defaultdict(list)
    executors = {}
    with event_log.open() as file:
        for line in file:
            event = json.loads(line)
            if event["Event"] == "SparkListenerExecutorAdded":
                executors[event["Executor ID"]] = event["Executor Info"]["Host"]
            elif event["Event"] == "SparkListenerTaskEnd":
                if event["Task End Reason"]["Reason"] != "Success":
                    continue
                task = event["Task Info"]
                stages[(event["Stage ID"], event["Stage Attempt ID"])].append({
                    "host": task["Host"],
                    "executor": task["Executor ID"],
                    "launch_ms": task["Launch Time"],
                    "finish_ms": task["Finish Time"],
                    "task_id": task["Task ID"],
                })

    proof = []
    for (stage, attempt), tasks in sorted(stages.items()):
        hosts = sorted({task["host"] for task in tasks})
        if len(hosts) < 2:
            continue
        overlap = None
        for first in tasks:
            for second in tasks:
                if first["host"] == second["host"]:
                    continue
                simultaneous_ms = min(first["finish_ms"], second["finish_ms"]) - max(first["launch_ms"], second["launch_ms"])
                if simultaneous_ms > 0 and (overlap is None or simultaneous_ms > overlap["overlap_ms"]):
                    overlap = {"first_task": first, "second_task": second, "overlap_ms": simultaneous_ms}
        if overlap:
            proof.append({
                "stage": stage, "attempt": attempt, "successful_tasks": len(tasks),
                "worker_hosts": hosts, **overlap,
            })

    return {
        "executor_hosts": executors,
        "stages_with_parallel_workers": len(proof),
        "worker_overlap_proven": bool(proof),
        "best_overlap": max(proof, key=lambda stage: stage["overlap_ms"]) if proof else None,
        "stages": proof,
    }


def main():
    analysis = json.loads((RESULTS / "analysis.json").read_text())
    application_id = analysis["application_id"]
    evidence = summarize(RESULTS / "events" / application_id)
    evidence["application_id"] = application_id
    target = RESULTS / "parallel.json"
    target.write_text(json.dumps(evidence, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({key: value for key, value in evidence.items() if key != "stages"}, ensure_ascii=False, indent=2))
    if not evidence["worker_overlap_proven"]:
        raise SystemExit("No concurrent tasks on different worker hosts were observed")


if __name__ == "__main__":
    main()
