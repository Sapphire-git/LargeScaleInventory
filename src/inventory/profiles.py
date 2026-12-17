"""Bounded generation plans. Default to the six hand-verifiable arrivals."""

from dataclasses import dataclass
from pathlib import Path
from shutil import disk_usage
from types import MappingProxyType

GIB = 1024**3


@dataclass(frozen=True)
class Profile:
    rows: int
    products: int
    sites: int
    ram_gib: int
    opt_in: bool = False


PROFILES = MappingProxyType({
    "tiny": Profile(6, 1, 2, 2),
    "small": Profile(10_000, 40, 4, 2),
    "medium": Profile(100_000, 400, 8, 3),
    "million": Profile(1_000_000, 1_000, 8, 4, True),
    "large": Profile(2_000_000, 2_000, 8, 4, True),
})


@dataclass(frozen=True)
class Resources:
    cpus: int
    available_ram: int
    free_disk: int


def available(directory: Path) -> Resources:
    """Measure the local target filesystem and respect cgroup v2 if present."""
    import psutil

    ram = psutil.virtual_memory().available
    limit = Path("/sys/fs/cgroup/memory.max")
    if limit.is_file():
        value = limit.read_text().strip()
        if value != "max":
            used = int(limit.with_name("memory.current").read_text())
            ram = min(ram, max(0, int(value) - used))
    return Resources(psutil.cpu_count() or 0, ram, disk_usage(directory).free)


def plan(name, seed, resources, *, allow_scale=False):
    if name not in PROFILES:
        raise ValueError(f"Choose a profile in {tuple(PROFILES)}")
    profile = PROFILES[name]
    if type(seed) is not int or not 0 <= seed <= 2**31 - 1:
        raise ValueError("Expected an integer seed between 0 and 2147483647")
    if profile.opt_in and allow_scale is not True:
        raise ValueError("Large profiles require explicit allow_scale=True")
    if resources.cpus < 1 or resources.available_ram < profile.ram_gib * GIB:
        raise RuntimeError(f"Need a CPU and {profile.ram_gib} GiB available RAM")
    if resources.free_disk < 2 * GIB + profile.rows * 1024:
        raise RuntimeError("Insufficient disk headroom for local generation")
    return profile
