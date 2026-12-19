"""Build a full-history Gold snapshot for an explicit range of UTC calendar days."""

import argparse
from datetime import date
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from inventory.profiles import available
from inventory.reporting import export_gold, gold_snapshot
from inventory.runtime import local_session
from inventory.silver import silver_snapshot


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bronze", type=Path)
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    parser.add_argument("--batch", action="append", help="Repeat to select a history prefix")
    parser.add_argument("--export", type=Path, help="New local Gold directory")
    parser.add_argument("--preview", action="store_true", help="Show up to ten rows per query")
    parser.add_argument("--allow-scale", action="store_true")
    args = parser.parse_args()
    print(available(Path.cwd()), file=sys.stderr)
    spark = local_session()
    try:
        with silver_snapshot(spark, args.bronze, batches=args.batch,
                             allow_scale=args.allow_scale) as silver:
            with gold_snapshot(silver, args.start, args.end) as gold:
                if args.preview:
                    for name, frame in gold.analyses(args.end).items():
                        print(name)
                        frame.show(10, truncate=False)
                if args.export:
                    export_gold(gold, args.export)
                print(json.dumps(gold.report, sort_keys=True))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
