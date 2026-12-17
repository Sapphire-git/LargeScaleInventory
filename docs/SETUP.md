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

## Automated setup with wheel verification

The following alternative adds integrity checks to the manual steps above. Start from a new wheel directory. Use the normal approved pip index for preparation. Never disable TLS. An initial install can use cached packages or build PySpark from its source distribution. Allow several GiB of disk space and time for a cold build. Do not use --no-index until the wheels are ready.

Linux or macOS

```sh
python3.12 -m venv .venv-build
.venv-build/bin/python -m pip install --timeout 180 pyspark==4.0.1 py4j==0.10.9.9
.venv-build/bin/python -m pip install --timeout 180 -r requirements.txt
.venv-build/bin/python -m pip check
.venv-build/bin/python scripts/wheels.py prepare
python3.12 -m venv .venv-offline
.venv-offline/bin/python scripts/wheels.py install
.venv-offline/bin/python scripts/check_env.py --spark
.venv-offline/bin/python -m unittest discover -s tests -v
.venv-offline/bin/python -m unittest discover -s tests/spark -v
```

Windows PowerShell

```powershell
py -3.12 -m venv .venv-build
.\.venv-build\Scripts\python.exe -m pip install --timeout 180 -r requirements.txt
.\.venv-build\Scripts\python.exe -m pip check
.\.venv-build\Scripts\python.exe scripts/wheels.py prepare
py -3.12 -m venv .venv-offline
.\.venv-offline\Scripts\python.exe scripts/wheels.py install
.\.venv-offline\Scripts\python.exe scripts/check_env.py --spark
.\.venv-offline\Scripts\python.exe -m unittest discover -s tests -v
.\.venv-offline\Scripts\python.exe -m unittest discover -s tests/spark -v
```

The helper selects requirements-linux-py312.lock for Linux x86_64 CPython 3.12 and requirements.txt elsewhere. It runs pip wheel with transitive dependencies and writes a local SHA-256 manifest. Install checks the wheel set and selected requirements digest, then uses pip with --no-index, --no-cache-dir, --only-binary=:all: and --find-links, followed by pip check. This detects accidental drift. Use only trusted wheel sets and manifests.

Run `python scripts/wheels.py verify` to check a prepared set. For an incomplete build, changed pins or a mismatch, prepare a new directory with `python scripts/wheels.py prepare wheelhouse/rebuild` and pass the same directory to install in a fresh environment. The helper refuses to overwrite an existing directory. Keep wheels and virtual environments local.
