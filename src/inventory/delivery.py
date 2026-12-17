"""Optional local delivery of raw synthetic sources for subsequent ingestion."""

import json
from pathlib import Path

from inventory.generator import DEFAULT_SEED, source_frames
from inventory.profiles import available, plan


def write_delivery(spark, directory: Path, name="tiny", seed=DEFAULT_SEED, *,
                   allow_scale=False) -> Path:
    """Create a new local JSON delivery. Consumers must require _READY.json."""
    directory = directory.resolve(strict=True)
    p = plan(name, seed, available(directory), allow_scale=allow_scale)
    frames = source_frames(spark, name, seed, allow_scale=allow_scale)
    target = directory / ("tiny" if name == "tiny" else f"{name}-{seed}")
    target.mkdir(exist_ok=False)
    expected = {
        "products": p.products, "categories": min(8, p.products),
        "suppliers": min(12, p.products), "warehouses": p.sites,
        "policies": p.products * p.sites, "events": p.rows,
    }
    for table, count in expected.items():
        uri = (target / table).as_uri()
        frame = frames[table]
        (frame.write.mode("errorifexists").option("ignoreNullFields", "false")
         .json(uri))
        loaded = spark.read.schema(frame.schema).option("mode", "FAILFAST").json(uri)
        if loaded.count() != count:
            raise RuntimeError(f"Unexpected count for {table}, delivery incomplete")
    manifest = {"version": 1, "profile": name,
                "seed": None if name == "tiny" else seed, "rows": expected}
    pending = target / "_READY.tmp"
    pending.write_text(json.dumps(manifest, sort_keys=True) + "\n", encoding="utf-8")
    pending.rename(target / "_READY.json")
    return target
