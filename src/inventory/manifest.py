"""Version-one delivery boundaries shared by the generator and Bronze reader."""

from dataclasses import dataclass
import json
from pathlib import Path

from inventory.profiles import available, plan
from inventory.tiny import tiny_batches


def table_counts(profile):
    return {
        "products": profile.products, "categories": min(8, profile.products),
        "suppliers": min(12, profile.products), "warehouses": profile.sites,
        "policies": profile.products * profile.sites, "events": profile.rows,
    }


@dataclass(frozen=True)
class Delivery:
    key: str
    rows: dict[str, int]
    batches: dict[str, int]
    files: dict[str, list[Path]]


def _parts(folder):
    if folder.is_symlink() or not folder.is_dir():
        raise ValueError(f"Missing or linked source table: {folder.name}")
    files = []
    for part in sorted(folder.iterdir()):
        if part.is_symlink() or not part.is_file():
            raise ValueError(f"Unsafe part in {folder.name}")
        if part.name.startswith("part-") and part.suffix == ".json":
            files.append(part)
        elif part.name != "_SUCCESS" and not (part.name.startswith(".")
                                               and part.name.endswith(".crc")):
            raise ValueError(f"Unexpected file in {folder.name}")
    if not files:
        raise ValueError(f"Missing JSON parts in {folder.name}")
    return files


def inspect_delivery(source: Path, destination: Path, *, allow_scale=False):
    """Fail closed before Spark reads data. Never use source values as arbitrary paths."""
    marker = source / "_READY.json"
    if source.is_symlink() or marker.is_symlink() or not marker.is_file():
        raise ValueError("Expected a completed delivery with _READY.json")
    if marker.stat().st_size > 16384:
        raise ValueError("Oversized delivery marker")
    data = json.loads(marker.read_text(encoding="utf-8"))
    if (not isinstance(data, dict) or set(data) != {"profile", "seed", "version", "rows"}
            or type(data["version"]) is not int or data["version"] != 1
            or not isinstance(data["profile"], str)):
        raise ValueError("Unsupported delivery manifest")
    name, seed = data["profile"], data["seed"]
    if name == "tiny" and seed is not None:
        raise ValueError("Tiny uses a fixed fixture")
    profile = plan(name, 0 if name == "tiny" else seed, available(destination),
                   allow_scale=allow_scale)
    key = "tiny" if name == "tiny" else f"{name}-{seed}"
    counts = table_counts(profile)
    if data["rows"] != counts or any(type(n) is not int for n in data["rows"].values()):
        raise ValueError("Manifest counts disagree with the source contract")
    if {item.name for item in source.iterdir()} != {*counts, marker.name}:
        raise ValueError("Unexpected or missing table in delivery")
    batches = ({b.batch_id: len(b.events) for b in tiny_batches()}
               if name == "tiny" else {key: profile.rows})
    return Delivery(key, counts, batches, {t: _parts(source / t) for t in counts})
