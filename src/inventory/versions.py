"""Single-machine snapshot publication. Only CURRENT.json makes a version visible."""

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from uuid import uuid4


@dataclass(frozen=True)
class Version:
    path: Path
    reference: dict
    parent: dict | None
    metadata: dict

    @property
    def id(self):
        return self.reference["id"]


def _root(path):
    if path.absolute() != path.resolve():
        raise ValueError("Use a direct state directory without links or parent traversal")
    return path.resolve()


@contextmanager
def _writer(root):
    """Nonblocking advisory lock. The OS releases it if the writer exits."""
    root.mkdir(parents=True, exist_ok=True)
    lock = root / ".writer.lock"
    if lock.is_symlink():
        raise ValueError("Unexpected writer link")
    with lock.open("a+b") as handle:
        try:
            if os.name == "nt":
                import msvcrt
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            raise RuntimeError("Writer active or local file locking unavailable") from exc
        yield


def _digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _files(directory):
    files = {}
    for path in sorted(directory.rglob("*")):
        if path.is_symlink() or not (path.is_file() or path.is_dir()):
            raise ValueError("Unexpected file in inventory version")
        if path.is_file() and path != directory / "_STATE.json":
            files[path.relative_to(directory).as_posix()] = _digest(path)
    if not files:
        raise ValueError("Empty inventory version")
    return files


def _open(root, ref):
    if (not isinstance(ref, dict) or set(ref) != {"id", "digest"}
            or not re.fullmatch(r"v-[0-9a-f]{32}", str(ref["id"]))):
        raise ValueError("Invalid version reference")
    path = root / ref["id"]
    state = path / "_STATE.json"
    if (path.is_symlink() or state.is_symlink() or not state.is_file()
            or _digest(state) != ref["digest"]):
        raise ValueError("Version manifest missing or changed")
    manifest = json.loads(state.read_text(encoding="utf-8"))
    if (manifest["format"] != 1 or manifest["id"] != ref["id"]
            or manifest["files"] != _files(path)):
        raise ValueError("Version contents failed verification")
    return Version(path, ref, manifest["parent"], manifest["metadata"])


def current(root: Path):
    """Resolve the pointer once, then verify its manifest and every stored file."""
    root = _root(root)
    pointer = root / "CURRENT.json"
    if pointer.is_symlink():
        raise ValueError("Unexpected pointer link")
    if not pointer.exists():
        return None
    return _open(root, json.loads(pointer.read_text(encoding="utf-8")))


def _save(path, value):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, sort_keys=True, indent=2, allow_nan=False)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())


def _activate(root, reference):
    with TemporaryDirectory(dir=root, prefix=".pointer-") as temp:
        pending = Path(temp) / "CURRENT.json"
        _save(pending, reference)
        os.replace(pending, root / "CURRENT.json")


def publish(root: Path, prepare):
    """Run prepare(previous, stage) under lock. Returning None is an exact replay."""
    root = _root(root)
    with _writer(root), TemporaryDirectory(dir=root, prefix=".stage-") as temp:
        prior = current(root)
        stage = Path(temp) / "version"
        stage.mkdir()
        metadata = prepare(prior, stage)
        if metadata is None:
            if prior is None:
                raise ValueError("Cannot replay without a previous version")
            return prior
        identifier = "v-" + uuid4().hex
        manifest = {"format": 1, "id": identifier,
                    "created_at": datetime.now(timezone.utc).isoformat(),
                    "parent": prior.reference if prior else None,
                    "metadata": metadata, "files": _files(stage)}
        _save(stage / "_STATE.json", manifest)
        ref = {"id": identifier, "digest": _digest(stage / "_STATE.json")}
        stage.rename(root / identifier)
        verified = _open(root, ref)
        # A crash here leaves an unreferenced version, never a partial current one.
        _activate(root, ref)
        return verified


def rollback(root: Path, expected_id: str):
    """Move back one verified parent. A retry cannot silently undo a second batch."""
    root = _root(root)
    with _writer(root):
        prior = current(root)
        if prior is None or prior.id != expected_id:
            raise ValueError("Current version changed or missing")
        if prior.parent is None:
            raise ValueError("No parent to restore")
        restored = _open(root, prior.parent)
        _activate(root, restored.reference)
        return restored
