#!/usr/bin/env python3
"""Render the W10 report figures from the recorded measured runs."""

import argparse
import json
from collections import defaultdict
from pathlib import Path
from statistics import median

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import StrMethodFormatter


ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "experiments/w10"
FIGURES = ROOT / "docs/public/figures"
COLORS = ("#216a9e", "#ac542b", "#2a7666")


def measured(path):
    groups = defaultdict(list)
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            run = json.loads(line)
            if not run["warmup"] and run.get("status", "ok") == "ok":
                groups[run["config"]].append(run)
    return groups


def draw(ax, x, groups, configs, value, *, label, color, offset=0):
    points = []
    for config in configs:
        runs = groups[config]
        if sorted(run["round"] for run in runs) != [1, 2, 3]:
            raise ValueError(f"Expected three measured repetitions for {config}")
        points.append([value(run) for run in runs])
    centers = [median(point) for point in points]
    lower = [center - min(point) for center, point in zip(centers, points)]
    upper = [max(point) - center for center, point in zip(centers, points)]
    ax.errorbar([v + offset for v in x], centers, yerr=(lower, upper),
                fmt="o-", capsize=3, color=color, label=label)


def spark_seconds(run):
    return run["result"]["seconds"]


def trino_seconds(run):
    return run["wall_s"]


def storage_format(spark):
    formats = ["raw-inferred", "raw-gz", "raw-gz-rawtier", "payload-parquet", "parquet", "iceberg"]
    labels = ["Raw gzip\ninferred", "Raw gzip\nexplicit", "Raw gzip\nraw tier", "Payload\nas text", "Typed\nParquet", "Iceberg"]
    x = list(range(len(formats)))
    fig, axes = plt.subplots(2, 1, sharex=True, figsize=(9.2, 6.3), layout="constrained")
    for query, color, offset in zip(("q1", "q2", "q4"), COLORS, (-0.10, 0, 0.10)):
        configs = [f"E1/{query}/{name}" for name in formats]
        draw(axes[0], x, spark, configs, spark_seconds, label=query.upper(), color=color, offset=offset)
        draw(axes[1], x, spark, configs, lambda r: r["s3_sent_bytes"] / 1e6,
             label=query.upper(), color=color, offset=offset)
    axes[0].set(ylabel="Elapsed time (s)", title="Spark queries on the weekly sample")
    axes[0].legend(ncol=3)
    axes[1].set(ylabel="S3 gateway traffic (MB, log scale)", yscale="log", xticks=x, xticklabels=labels)
    return fig


def partitioning(spark, trino):
    layouts = ["L1", "L2", "L3", "L1F", "L1F-compacted"]
    labels = ["L1", "L2", "L3", "L1F", "L1F\ncompacted"]
    x = list(range(len(layouts)))
    files = [median(row["result"]["files"] for row in spark[f"E3/write/{layout}"]) for layout in layouts[:-1]]
    maintenance = RESULTS.joinpath("maintenance.log").read_text(encoding="utf-8").splitlines()
    compacted = [json.loads(line.removeprefix("BDSP_RESULT ")) for line in maintenance if line.startswith("BDSP_RESULT ")]
    files.append(next(row["files_after"] for row in compacted if row["table"] == "exp.events_l1f"))
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.8), layout="constrained")
    bars = axes[0].bar(x, files, color=COLORS[0])
    axes[0].bar_label(bars, fmt=lambda value: f"{value:,.0f}", padding=3)
    axes[0].set(title="Iceberg data files", ylabel="File count (log scale)", yscale="log", ylim=(25, 5000))
    draw(axes[1], x, trino, [f"E3/q3/{layout}" for layout in layouts], trino_seconds,
         label="Q3", color=COLORS[1])
    axes[1].set(title="Single-repository history (Trino Q3)", ylabel="Elapsed time (s)")
    for ax in axes:
        ax.set(xticks=x, xticklabels=labels)
    return fig


def scalability(spark, trino):
    scale = ("S10", "S50", "SFULL")
    sizes = [10.15, 49.69, 85.28]
    executors = [1, 2, 3]
    fig, axes = plt.subplots(2, 2, figsize=(10, 6.9), layout="constrained")
    draw(axes[0, 0], sizes, spark, [f"E2/parse/{scale_id}-x3" for scale_id in scale], spark_seconds,
         label="W-PARSE", color=COLORS[0])
    draw(axes[0, 1], sizes, spark, [f"E2/wagg/{scale_id}-x3" for scale_id in scale], spark_seconds,
         label="Spark W-AGG", color=COLORS[2])
    draw(axes[0, 1], sizes, trino, [f"E2/q2/{scale_id}" for scale_id in scale], trino_seconds,
         label="Trino Q2", color=COLORS[1])
    axes[0, 0].set(title="Spark W-PARSE by input size", ylabel="Elapsed time (s)")
    axes[0, 1].set(title="Analytical queries by input size", ylabel="Elapsed time (s, log scale)", yscale="log")
    axes[0, 1].legend()
    for ax in axes[0]:
        ax.set(xlabel="Curated input events (millions)", xticks=sizes)
        ax.xaxis.set_major_formatter(StrMethodFormatter("{x:.2f}"))
    draw(axes[1, 0], executors, spark, [f"E4/parse/8d-x{n}-disk" for n in executors], spark_seconds,
         label="W-PARSE", color=COLORS[0])
    draw(axes[1, 1], executors, spark, [f"E4/wagg/SFULL-x{n}-rerun" for n in executors], spark_seconds,
         label="W-AGG", color=COLORS[2])
    axes[1, 0].set(title="W-PARSE scale-out (8 days)")
    axes[1, 1].set(title="W-AGG scale-out (full dataset)")
    for ax in axes[1]:
        ax.set(xlabel="Spark executors", ylabel="Elapsed time (s)", xticks=executors, ylim=(0, None))
    return fig


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--only", nargs="+", choices=("storage-format", "partitioning", "scalability"))
    selected = parser.parse_args().only
    plt.rcParams.update({"axes.grid": True, "axes.axisbelow": True, "axes.spines.top": False,
                         "axes.spines.right": False, "grid.alpha": 0.24, "savefig.dpi": 180})
    spark = measured(RESULTS / "spark_runs.jsonl")
    trino = measured(RESULTS / "trino_runs.jsonl")
    FIGURES.mkdir(parents=True, exist_ok=True)
    plots = (("storage-format", storage_format, (spark,)), ("partitioning", partitioning, (spark, trino)),
             ("scalability", scalability, (spark, trino)))
    for name, plot, measurements in plots:
        if selected and name not in selected:
            continue
        fig = plot(*measurements)
        fig.savefig(FIGURES / f"w10-{name}.png")
        plt.close(fig)


if __name__ == "__main__":
    main()
