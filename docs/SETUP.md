# Local setup

Use CPython 3.12, Git and OpenJDK 21. Put java on PATH and point JAVA_HOME at the JDK. Start at the repository root. Use a new virtual environment. Linux x86_64 is the tested target. Windows and macOS commands are provided for adaptation and have not been run here.

## Prepare packages once

On a machine with package access and matching platform, CPU and Python, build a wheel directory. Building the PySpark wheel can require several GiB of temporary space. Keep packages and environments out of Git. Transfer the wheel directory locally if needed.

Linux x86_64 with Python 3.12 uses the full resolved dependency list.

```sh
python3.12 -m venv .venv-build
.venv-build/bin/python -m pip wheel --wheel-dir wheelhouse -r requirements-linux-py312.lock
```

On macOS use the same commands with requirements.txt for platform-specific resolution. On PowerShell use

```powershell
py -3.12 -m venv .venv-build
.\.venv-build\Scripts\python.exe -m pip wheel --wheel-dir wheelhouse -r requirements.txt
```

## Install and run offline

On Linux use the commands below. On macOS replace the lock filename with requirements.txt.

```sh
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install --no-index --find-links wheelhouse -r requirements-linux-py312.lock
python -m pip check
python -m ipykernel install --sys-prefix --name python3
python scripts/check_env.py --spark
python -m unittest discover -s tests -v
python scripts/check_notebook.py
```

On Windows PowerShell activate the matching environment, then use the same commands starting at pip check. If activation is disabled, substitute the environment's python.exe for python throughout.

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --no-index --find-links wheelhouse -r requirements.txt
```

The standard-library suite and preflight without --spark also work before installing dependencies. The Spark smoke uses a temporary directory, loopback, two threads and UTC. It expects a SQL and Parquet round trip with closing=5. The notebook check copies tracked working files into a temporary directory, validates the sole notebook, verifies kernel identity and executes it without saving outputs. It tests only the lessons implemented so far.

For a missing wheel, rebuild the wheel directory on a matching platform with the full dependency list. For gateway errors check java -version and JAVA_HOME in the same terminal and retry from a fresh process. If Jupyter chooses a different interpreter, activate the intended venv, inspect python -m jupyter kernelspec list and register the kernel in that environment again. Check memory, free disk and CPU before increasing volume.

If the environment prevents Jupyter from binding sockets, launch a new process with `python scripts/check_notebook.py --embedded`. This starts a fresh in-process IPython kernel and uses nbclient to run each cell. It needs no registered kernel or TCP listener. It checks exceptions and execution counts. It does not validate external kernel startup or output rendering. Apply a process timeout when automating it because an embedded kernel cannot interrupt a blocked cell. The hosted Linux check used this mode.
