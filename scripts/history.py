"""Maintain one versioned inventory history on a local filesystem."""

import argparse
from datetime import date
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from inventory.incremental import update, verify_rebuild
from inventory.profiles import available
from inventory.runtime import local_session
from inventory.versions import current, rollback


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("state", type=Path, help="Separate local directory for this history")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("status", help="Verify and print the active snapshot")
    undo = commands.add_parser("rollback", help="Restore one verified parent")
    undo.add_argument("expected_id", help="Current version ID from status")
    for action in ("apply", "backfill", "verify"):
        cmd = commands.add_parser(action)
        cmd.add_argument("bronze", type=Path, help="Original Bronze landing")
        cmd.add_argument("--allow-scale", action="store_true")
        if action == "apply":
            cmd.add_argument("batch")
        if action != "verify":
            cmd.add_argument("start", type=date.fromisoformat)
            cmd.add_argument("end", type=date.fromisoformat)
    return parser.parse_args()


def run(args):
    if args.command == "status":
        return current(args.state)
    if args.command == "rollback":
        return rollback(args.state, args.expected_id)
    print(available(Path.cwd()), file=sys.stderr)
    spark = local_session()
    try:
        locations = spark, args.bronze, args.state
        if args.command == "verify":
            return verify_rebuild(*locations, allow_scale=args.allow_scale)
        if args.command == "apply":
            return update(*locations, args.start, args.end, batch=args.batch,
                          allow_scale=args.allow_scale)
        active = current(args.state)
        if active is None:
            raise ValueError("Apply a batch before backfill")
        first, last = map(date.fromisoformat, active.metadata["window"])
        return update(*locations, first, last, backfill=(args.start, args.end),
                      allow_scale=args.allow_scale)
    finally:
        spark.stop()


def main():
    args = arguments()
    try:
        result = run(args)
        if result is None:
            raise ValueError("No published history")
    except (ValueError, OSError, RuntimeError) as exc:
        raise SystemExit(f"{args.command} failed: {exc}") from exc
    print(json.dumps({"command": args.command, "version": result.id,
                      "parent": result.parent["id"] if result.parent else None,
                      "snapshot": result.metadata}, sort_keys=True))


if __name__ == "__main__":
    main()
