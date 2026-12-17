"""Execute the tracked teaching notebook in a disposable project copy."""

import argparse
from contextlib import chdir
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory

from ipykernel.inprocess.blocking import BlockingInProcessKernelClient
from ipykernel.inprocess.manager import InProcessKernelManager
import nbformat
from nbclient import NotebookClient

ROOT = Path(__file__).resolve().parents[1]
BOOK = Path("notebooks/FINAL_HANDOFF.ipynb")


class LocalClient(BlockingInProcessKernelClient):
    """Bridge nbclient keywords to ipykernel 6's synchronous client."""

    def wait_for_ready(self, timeout=None):
        return super().wait_for_ready()

    def execute(self, code, stop_on_error=True, **kwargs):
        # The client executes one cell at a time. nbclient raises on errors.
        return super().execute(code, **kwargs)


def run_embedded(book, directory):
    with chdir(directory):
        manager = InProcessKernelManager(client_class=f"{__name__}.LocalClient")
        manager.start_kernel()
        try:
            NotebookClient(book, km=manager, force_raise_errors=True).execute()
        finally:
            manager.shutdown_kernel()


def verify(embedded=False):
    paths = subprocess.check_output(["git", "ls-files", "-z"], cwd=ROOT).split(b"\0")
    with TemporaryDirectory() as temp:
        work = Path(temp)
        for raw in filter(None, paths):
            path = Path(raw.decode("utf-8"))
            source = ROOT / path
            if not source.resolve().is_relative_to(ROOT) or source.is_symlink():
                raise ValueError(f"Unexpected tracked path {path}")
            (work / path).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, work / path)
        if list(work.rglob("*.ipynb")) != [work / BOOK]:
            raise ValueError("Expected only the authoritative teaching notebook")
        book = nbformat.read(work / BOOK, as_version=4)
        nbformat.validate(book)
        code = [cell for cell in book.cells if cell.cell_type == "code"]
        if not code or any(cell.outputs or cell.execution_count is not None for cell in code):
            raise ValueError("Expected executable cells with cleared outputs")
        # Fail if Jupyter silently picked a different Python environment.
        probe = f"import sys\nassert sys.prefix == {sys.prefix!r}, sys.prefix\ndel sys"
        book.cells.insert(0, nbformat.v4.new_code_cell(probe))
        if embedded:
            run_embedded(book, work / BOOK.parent)
        else:
            client = NotebookClient(book, kernel_name="python3", timeout=180,
                                    force_raise_errors=True)
            client.execute(cwd=str(work / BOOK.parent))
        if any(cell.source.strip() and cell.execution_count is None for cell in code):
            raise RuntimeError("A notebook cell was skipped")
        print(f"PASS nbformat and fresh kernel: {len(code)} code cells in disposable copy")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--embedded", action="store_true",
                        help="Start a fresh in-process IPython kernel without TCP")
    verify(parser.parse_args().embedded)
