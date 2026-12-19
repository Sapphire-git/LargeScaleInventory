"""Measure direct versus salted sums on a pinned small inventory version."""

import argparse
from contextlib import redirect_stdout
from dataclasses import asdict
import io
import json
from pathlib import Path
import platform
import re
from statistics import median
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter_ns

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
import psutil
from pyspark.sql import functions as F
from inventory.profiles import available, plan
from inventory.runtime import local_session, settings
from inventory.skew import direct, require_equal, salted, with_salt
from inventory.versions import current

METHODS = {"direct": direct, "salted": salted}


def task_metrics(directory, trials):
    """Map successful tasks to timed actions by Spark job group. Exclude probes."""
    groups = {}
    reads = {trial: {} for trial in trials}
    totals = {trial: dict(jobs=0, tasks=0, written_bytes=0, written_records=0,
                          read_bytes=0, memory_spill=0, disk_spill=0) for trial in trials}
    for path in directory.glob("local-*"):
        with path.open(encoding="utf-8") as source:
            for line in source:
                event = json.loads(line)
                if event["Event"] == "SparkListenerJobStart":
                    group = (event.get("Properties") or {}).get("spark.jobGroup.id")
                    if group in totals:
                        totals[group]["jobs"] += 1
                        groups.update(dict.fromkeys(event["Stage IDs"], group))
                if event["Event"] != "SparkListenerTaskEnd":
                    continue
                group = groups.get(event["Stage ID"])
                if group is None:
                    continue
                if event["Task End Reason"]["Reason"] != "Success":
                    raise ValueError("Interrupted trial")
                metric = event["Task Metrics"]
                write = metric["Shuffle Write Metrics"]
                read = metric["Shuffle Read Metrics"]
                stage = reads[group].setdefault(event["Stage ID"], {})
                stage[event["Task Info"]["Index"]] = read["Total Records Read"]
                t = totals[group]
                t["tasks"] += 1
                t["written_bytes"] += write["Shuffle Bytes Written"]
                t["written_records"] += write["Shuffle Records Written"]
                t["read_bytes"] += read["Local Bytes Read"] + read["Remote Bytes Read"]
                t["memory_spill"] += metric["Memory Bytes Spilled"]
                t["disk_spill"] += metric["Disk Bytes Spilled"]
    for group, values in totals.items():
        if not values["tasks"]:
            raise ValueError(f"Missing Spark task evidence for {group}")
        trials[group].update(values)
        trials[group]["read_records_by_stage_and_task"] = [
            [tasks[k] for k in sorted(tasks)] for _, tasks in sorted(reads[group].items())]


def distribution(legs, keys, partitions):
    # Hypothetical raw row placement before partial aggregation and AQE.
    bucket = F.pmod(F.hash(*keys), F.lit(partitions)).alias("bucket")
    sizes = dict(legs.groupBy(bucket).count().collect())
    return [sizes.get(i, 0) for i in range(partitions)]


def measure(spark, legs, mode, directory, trials):
    context = spark.sparkContext
    spark.conf.set("spark.sql.adaptive.enabled", mode)
    keys = require_equal(direct(legs), salted(legs))
    if spark.conf.get("spark.sql.adaptive.enabled") != mode:
        raise ValueError("Unexpected AQE setting")
    if not 1 <= keys <= 40:
        raise ValueError("Only the bounded small output may be collected")
    reference = None
    times = {name: [] for name in METHODS}
    for pair in range(5):
        order = list(METHODS)
        if pair in (2, 4):
            order.reverse()
        for name in order:
            group = f"aqe-{mode}-{pair}-{name}"
            frame = METHODS[name](legs)
            context.setJobGroup(group, group)
            try:
                start = perf_counter_ns()
                rows = frame.collect()
                elapsed = (perf_counter_ns() - start) / 1e6
            finally:
                context.setLocalProperty("spark.jobGroup.id", None)
                context.setLocalProperty("spark.job.description", None)
            if reference is None:
                reference = sorted(rows)
            if sorted(rows) != reference or len(rows) != keys:
                raise ValueError("Unexpected result during trial")
            if pair == 0:
                continue
            trials[group] = {"ms": elapsed}
            times[name].append(elapsed)
            if pair == 1:
                out = io.StringIO()
                with redirect_stdout(out):
                    frame.explain(mode="formatted")
                # Drop the host path, while retaining actual operators and metrics.
                clean = re.sub(r"file:[^\]]*/legs", "file:<snapshot>/legs", out.getvalue())
                clean = "\n".join(line.rstrip() for line in clean.splitlines()).strip() + "\n"
                (directory / f"aqe-{mode}-{name}.txt").write_text(clean, encoding="utf-8")
    return {"keys": keys, "net": sum(r.net for r in reference),
            "median_ms": {k: median(v) for k, v in times.items()}}


def benchmark(state, directory, revision):
    version = current(state)
    if version is None or not version.metadata["delivery"].startswith("small-"):
        raise ValueError("Supply a verified small history")
    if directory.resolve().is_relative_to(state.resolve()):
        raise ValueError("Keep reports outside history")
    seed = int(version.metadata["delivery"].split("-")[1])
    resources = available(ROOT)
    plan("small", seed, resources)
    java = subprocess.run(["java", "-version"], check=True, capture_output=True, text=True)
    directory.mkdir(parents=True, exist_ok=False)
    resources = available(directory)
    plan("small", seed, resources)
    source = version.path / "legs"
    parts = list(source.glob("*.parquet"))
    report = {"revision": revision, "platform": platform.system(), "arch": platform.machine(),
              "python": platform.python_version(), "java": java.stderr.splitlines()[0],
              "ram": psutil.virtual_memory().total, "resources": asdict(resources),
              "settings": settings(), "seed": seed,
              "manifest_digest": version.reference["digest"], "files": len(parts),
              "bytes": sum(p.stat().st_size for p in parts), "trials": {}}
    with TemporaryDirectory(dir=directory) as temp:
        spark = local_session(event_log=temp)
        try:
            report["spark"] = spark.version
            legs = spark.read.parquet(source.as_uri()).select("sku", "event_id", "delta")
            stats = legs.agg(F.count("*").alias("rows"),
                             F.count_if(F.col("sku") == "SKU-1").alias("hot")).first()
            if stats.rows != version.metadata["quality"]["legs"]:
                raise ValueError("Unexpected input size")
            report.update(stats.asDict())
            n = settings()["shuffle_partitions"]
            report["raw_hash_rows"] = {
                "direct": distribution(legs, ["sku"], n),
                "salted": distribution(with_salt(legs), ["sku", "salt"], n)}
            if any(sum(counts) != stats.rows for counts in report["raw_hash_rows"].values()):
                raise ValueError("Missing input partitions")
            for mode in ("false", "true"):
                report[mode] = measure(spark, legs, mode, directory, report["trials"])
        finally:
            spark.stop()
        task_metrics(Path(temp), report["trials"])
    (directory / "metrics.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("state", type=Path)
    parser.add_argument("output", type=Path, help="New local directory for plans and metrics")
    parser.add_argument("--revision", help="Verified upstream SHA for a connector checkout")
    args = parser.parse_args()
    changed = subprocess.run(["git", "diff", "--quiet", "HEAD", "--", "src", "configs",
                              "scripts/skew.py"], cwd=ROOT)
    if changed.returncode:
        parser.error("Benchmark source must match the checkout")
    sha = args.revision or subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    if not re.fullmatch("[a-f0-9]{40}", sha):
        parser.error("Expected a full Git SHA")
    print(json.dumps(benchmark(args.state, args.output, sha), indent=2))
