"""Prepare a local wheel set once, then install it without contacting an index."""

import argparse
import hashlib
import json
import platform
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
LOCKED = (sys.platform == "linux" and platform.machine() == "x86_64"
          and platform.python_implementation() == "CPython"
          and sys.version_info[:2] == (3, 12))
REQUIREMENTS = ROOT / ("requirements-linux-py312.lock" if LOCKED else "requirements.txt")
MANIFEST = "manifest.json"


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def inventory(directory):
    wheels = sorted(directory.glob("*.whl"))
    if not wheels:
        raise ValueError("No wheels found. Run prepare first.")
    return {
        "requirements_sha256": digest(REQUIREMENTS),
        "wheels": {path.name: digest(path) for path in wheels},
    }


def verify(directory):
    manifest = directory / MANIFEST
    if not manifest.is_file():
        raise ValueError("Missing manifest. Prepare a new wheel directory.")
    expected = json.loads(manifest.read_text(encoding="utf-8"))
    if inventory(directory) != expected:
        raise ValueError("Wheel set or requirements changed. Prepare a new directory.")
    print(f"Verified {len(expected['wheels'])} local wheels", flush=True)


def pip(*args):
    subprocess.run([sys.executable, "-m", "pip", "--disable-pip-version-check",
                    *map(str, args)], check=True)


def prepare(directory):
    directory.mkdir(parents=True, exist_ok=False)
    pip("wheel", "--timeout", "180", "--progress-bar", "off",
        "--wheel-dir", directory, "-r", REQUIREMENTS)
    manifest = directory / MANIFEST
    manifest.write_text(json.dumps(inventory(directory), indent=2) + "\n",
                        encoding="utf-8")
    verify(directory)


def install(directory):
    if sys.prefix == sys.base_prefix:
        raise ValueError("Install inside a fresh virtual environment")
    verify(directory)
    pip("install", "--no-index", "--no-cache-dir", "--only-binary=:all:",
        "--find-links", directory, "-r", REQUIREMENTS)
    pip("check")


if __name__ == "__main__":
    commands = {"prepare": prepare, "verify": verify, "install": install}
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=commands)
    parser.add_argument("directory", type=Path, nargs="?", default=Path("wheelhouse"))
    args = parser.parse_args()
    try:
        commands[args.action](args.directory.resolve())
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        raise SystemExit(str(exc)) from exc
