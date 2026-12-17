# Local setup

From the repository root use CPython 3.12 with venv. The standard-library tests require no downloads. For Spark, target OpenJDK 21 with java on PATH and JAVA_HOME set to its installation directory. The exact direct pins in requirements.txt are candidates pending a clean full installation. The local smoke uses a throwaway directory, loopback networking, UTC and two worker threads. It does not validate the inventory pipeline.

## Linux or macOS

```sh
python3.12 -m venv .venv
. .venv/bin/activate
python scripts/check_env.py
python -m unittest discover -s tests -v
```

## Windows PowerShell

```powershell
py -3.12 -m venv .venv
.\\.venv\\Scripts\\python.exe scripts/check_env.py
.\\.venv\\Scripts\\python.exe -m unittest discover -s tests -v
```

## Spark and teaching dependencies

Use a compatible local wheel directory with all transitive dependencies. Replace WHEELHOUSE with its path. In PowerShell substitute .\\.venv\\Scripts\\python.exe for python if the environment is inactive.

```sh
python -m pip install --no-index --find-links WHEELHOUSE -r requirements.txt
python -m pip check
python scripts/check_env.py --spark
```

Expect the smoke to print PASS with closing=5. If a wheel is missing, locate a compatible full wheel set before retrying. A source archive alone may require build dependencies. On Java errors check java -version and JAVA_HOME in the same terminal. Restart from a clean process with no existing Spark session. Keep the project on local storage and check available RAM, CPU and disk before increasing size. No scale run is enabled by default.

For offline wheel preparation on an already equipped build machine with an approved package source, the setup command is `python -m pip wheel --wheel-dir WHEELHOUSE -r requirements.txt`. Match OS, CPU and interpreter to the target. This preparation was not run in the hosted session. Do not commit packages.
