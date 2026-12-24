"""Generate figures for the cluster architecture, trip counts and benchmark."""
import csv
import json
from datetime import date
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

from matplotlib import dates, pyplot as plt
from matplotlib.patches import FancyArrowPatch
from matplotlib.ticker import FuncFormatter


RESULTS = Path(__file__).resolve().parents[1] / "results"


def plot_daily_trips():
    with (RESULTS / "daily_trips.csv").open(newline="") as stream:
        counts = [(date.fromisoformat(row["pickup_date"]), int(row["trip_count"]))
                  for row in csv.DictReader(stream)]
    peak_day, peak_count = max(counts, key=lambda row: row[1])
    fig, axis = plt.subplots(figsize=(8.0, 3.2), layout="constrained")
    axis.plot([day for day, _ in counts], [count / 1000 for _, count in counts],
              color="#343434", linewidth=1.1)
    axis.scatter(peak_day, peak_count / 1000, color="black", s=26, zorder=3)
    axis.annotate(f"{peak_day:%d.%m.%Y}: {peak_count:,}".replace(",", " "),
                  xy=(peak_day, peak_count / 1000), xytext=(0.60, 0.96),
                  textcoords="axes fraction", ha="center",
                  arrowprops={"arrowstyle": "->", "color": "#444444"})
    axis.set_ylim(0, peak_count / 1000 * 1.16)
    axis.set_xlabel("Дата посадки, 2023 год")
    axis.set_ylabel("Поездок, тыс.")
    axis.xaxis.set_major_locator(dates.MonthLocator())
    axis.xaxis.set_major_formatter(dates.DateFormatter("%d.%m"))
    axis.grid(axis="y", color="#dddddd", linewidth=0.6)
    axis.spines[["top", "right"]].set_visible(False)
    fig.savefig(RESULTS / "daily_trips.png", dpi=220)
    plt.close(fig)


def plot_architecture():
    fig, axis = plt.subplots(figsize=(8.0, 3.35), layout="constrained")
    axis.set(xlim=(0, 10), ylim=(0, 5))
    axis.axis("off")
    nodes = {
        "master": (5, 4.4, "Spark Master\nУправление ресурсами"),
        "driver": (2, 2.85, "Драйвер PySpark\nJupyterLab / spark-submit"),
        "worker1": (5.25, 2.85, "Spark Worker 1\nИсполнитель"),
        "worker2": (8.5, 2.85, "Spark Worker 2\nИсполнитель"),
        "history": (2, 1, "Spark History Server\nЧитает журнал событий"),
        "minio": (7, 1, "MinIO\nCSV и Parquet"),
    }
    links = [
        ((2.65, 3.23), (4.12, 4.05), "->"),
        ((5.1, 4.05), (5.2, 3.26), "->"),
        ((5.85, 4.05), (7.95, 3.25), "->"),
        ((2, 2.44), (2, 1.40), "->"),
        ((5.58, 2.44), (6.59, 1.40), "<->"),
        ((8.27, 2.44), (7.38, 1.40), "<->"),
    ]
    for start, end, style in links:
        axis.add_patch(FancyArrowPatch(start, end, arrowstyle=style, mutation_scale=11,
                                       linewidth=1, color="#555555"))
    for _, (x, y, label) in nodes.items():
        axis.text(x, y, label, ha="center", va="center", fontsize=10,
                  bbox={"boxstyle": "round,pad=0.4", "facecolor": "#f4f4f4", "edgecolor": "#4b4b4b"})
    axis.text(0.55, 1.92, "Журнал событий", fontsize=9, va="center")
    axis.text(7, 0.28, "Исходный CSV загружается из Kaggle", fontsize=9, ha="center")
    fig.savefig(RESULTS / "cluster_architecture.png", dpi=220)
    plt.close(fig)


def plot_worker_benchmark():
    benchmark = json.loads((RESULTS / "benchmark.json").read_text())
    fig, axis = plt.subplots(figsize=(8, 2.45), layout="constrained")
    all_times = [trial["seconds"] for trial in benchmark["trials"]]
    margin = (max(all_times) - min(all_times)) * 0.18
    axis.set_xlim(min(all_times) - margin, max(all_times) + margin)
    axis.set_ylim(-0.45, 1.50)

    for row, workers in ((1, 1), (0, 2)):
        times = [trial["seconds"] for trial in benchmark["trials"] if trial["workers"] == workers]
        midpoint = benchmark["median_seconds"][str(workers)]
        label = f"{midpoint:.3f}".replace(".", ",")
        # Stack the three markers vertically so close measurements are visible.
        levels = [row + (index - (len(times) - 1) / 2) * 0.13 for index in range(len(times))]
        axis.vlines(midpoint, row - 0.22, row + 0.22, color="#242424", linewidth=2)
        axis.scatter(times, levels, s=33, facecolors="white", edgecolors="#242424",
                     linewidths=1.2, zorder=3)
        axis.text(midpoint, row + 0.26, f"Медиана {label} с", ha="center",
                  va="bottom", fontsize=10)

    axis.set_yticks([1, 0], ["1 Worker", "2 Worker"])
    axis.tick_params(axis="y", length=0)
    axis.set_xlabel("Время пяти запросов, с")
    axis.xaxis.set_major_formatter(FuncFormatter(lambda value, _: f"{value:g}".replace(".", ",")))
    axis.grid(axis="x", color="#dddddd", linewidth=0.6)
    axis.spines[["top", "right", "left"]].set_visible(False)
    fig.savefig(RESULTS / "worker_benchmark.png", dpi=220)
    plt.close(fig)


if __name__ == "__main__":
    plot_architecture()
    plot_daily_trips()
    plot_worker_benchmark()
