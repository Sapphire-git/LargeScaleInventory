"""Validate an audited Bronze delivery, optionally exporting a new Silver directory."""

import argparse
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from inventory.profiles import available
from inventory.runtime import local_session
from inventory.silver import export_silver, silver_snapshot


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bronze", type=Path, help="Bronze directory containing _AUDIT.json")
    parser.add_argument("--export", type=Path, help="New local snapshot directory")
    parser.add_argument("--allow-scale", action="store_true")
    args = parser.parse_args()
    print(available(Path.cwd()), file=sys.stderr)
    spark = local_session()
    try:
        with silver_snapshot(spark, args.bronze, allow_scale=args.allow_scale) as result:
            if args.export:
                export_silver(result, args.export)
            print(json.dumps(result.report, sort_keys=True))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
