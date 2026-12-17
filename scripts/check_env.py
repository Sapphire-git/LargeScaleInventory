"""Run from the repository root. Spark startup requires explicit --spark."""

import argparse
from importlib.metadata import PackageNotFoundError, version
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from inventory.runtime import local_session, settings


def smoke():
    with tempfile.TemporaryDirectory() as directory:
        previous = Path.cwd()
        try:
            os.chdir(directory)
            spark = local_session()
            try:
                if spark.sparkContext.master != settings()["master"]:
                    raise RuntimeError("Unexpected Spark master")
                if spark.conf.get("spark.sql.session.timeZone") != "UTC":
                    raise RuntimeError("Unexpected Spark timezone")
                uri = (Path(directory) / "smoke").as_uri()
                spark.sql("SELECT 10 - 3 - 2 AS closing").write.parquet(uri)
                if spark.read.parquet(uri).first().closing != 5:
                    raise RuntimeError("Wrong Parquet round trip result")
                print(f"PASS Spark {spark.version} SQL and Parquet closing=5")
            finally:
                spark.stop()
        finally:
            os.chdir(previous)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--spark", action="store_true")
    args = parser.parse_args()
    print(platform.system(), platform.machine(), "Python", platform.python_version())
    print("isolated:", sys.prefix != sys.base_prefix, "CPU:", os.cpu_count(),
          "free GiB:", round(shutil.disk_usage(ROOT).free / 2**30, 1))
    print("config:", settings())
    if shutil.which("java"):
        java = subprocess.run(["java", "-version"], capture_output=True, text=True,
                              check=True, timeout=15)
        print((java.stderr or java.stdout).splitlines()[0])
    elif args.spark:
        raise SystemExit("OpenJDK is required")
    else:
        print("Java missing")
    missing = []
    for line in (ROOT / "requirements.txt").read_text().splitlines():
        if "==" not in line:
            continue
        name, target = line.split("==")
        try:
            actual = version(name)
        except PackageNotFoundError:
            actual = "missing"
        print(name, actual, "target", target)
        if actual != target:
            missing.append(name)
    if args.spark:
        if any(name in missing for name in ("pyspark", "py4j")):
            raise SystemExit("Spark dependencies missing or off pin")
        smoke()
    else:
        print("Spark smoke not requested")


if __name__ == "__main__":
    main()
