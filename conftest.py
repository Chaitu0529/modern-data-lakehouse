"""
conftest.py — project-level pytest configuration
-------------------------------------------------
Sets PYSPARK_PYTHON to Python 3.11 before any test module is imported.

PySpark 3.5.x worker processes are incompatible with Python 3.12+.
Running workers under 3.13 causes silent socket "Connection reset" errors.
This conftest resolves Python 3.11 once at collection time so every
test in every file picks up the correct worker executable.
"""

import os
import shutil
import subprocess
import sys


def _find_python311() -> str:
    """Return path to Python 3.11, or current interpreter as fallback."""
    if sys.version_info < (3, 12):
        return sys.executable
    py = shutil.which("py")
    if py:
        try:
            out = subprocess.check_output(
                [py, "-3.11", "-c", "import sys; print(sys.executable)"],
                timeout=5, text=True, stderr=subprocess.DEVNULL,
            ).strip()
            if out and os.path.isfile(out):
                return out
        except Exception:
            pass
    py311 = shutil.which("python3.11")
    if py311:
        return py311
    return sys.executable


_worker_python = _find_python311()
os.environ["PYSPARK_PYTHON"] = _worker_python
# Driver stays as calling Python (3.13 is fine for the driver)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
