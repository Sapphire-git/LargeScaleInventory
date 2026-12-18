"""Ingest a ready local source. Print one audit summary without printing source rows."""

import argparse
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from inventory.bronze import ingest
from inventory.profiles import available
from inventory.runtime import local_session


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="Directory with _READY.json")
    parser.add_argument("--root", type=Path, default=ROOT / "data" / "bronze")
    parser.add_argument("--allow-scale", action="store_true")
    args = parser.parse_args()
    if args.root.absolute() != args.root.resolve():
        parser.error("Use a direct local output path without links or parent traversal")
    print(available(Path.cwd()), file=sys.stderr)
    spark = local_session()
    try:
        result = ingest(spark, args.source, args.root, allow_scale=args.allow_scale)
        print(json.dumps({k: result[k] for k in ("delivery", "status", "loaded_at",
                                                  "rows", "batches")}, sort_keys=True))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
