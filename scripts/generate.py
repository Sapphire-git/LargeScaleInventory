"""Inspect synthetic input counts in local Spark or export a new local JSON delivery."""

import argparse
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from inventory.delivery import write_delivery
from inventory.generator import DEFAULT_SEED, source_frames, summary
from inventory.profiles import PROFILES, available, plan
from inventory.runtime import local_session


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=PROFILES, default="tiny")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--allow-scale", action="store_true")
    parser.add_argument("--export", action="store_true", help="Create under data/sources")
    args = parser.parse_args()
    resources = available(Path.cwd())
    print(resources)
    profile = plan(args.profile, args.seed, resources, allow_scale=args.allow_scale)
    spark = local_session()
    try:
        if args.export:
            folder = ROOT / "data" / "sources"
            if folder.resolve() != folder:
                raise ValueError("Expected a local data directory without symlinks")
            folder.mkdir(parents=True, exist_ok=True)
            print(write_delivery(spark, folder, args.profile, args.seed,
                                 allow_scale=args.allow_scale))
            return
        tables = source_frames(spark, args.profile, args.seed, allow_scale=args.allow_scale)
        stats = summary(tables["events"])
        if stats["occurrences"] != profile.rows:
            raise RuntimeError("Source count mismatch")
        print(args.profile, "fixed" if args.profile == "tiny" else args.seed, stats)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
