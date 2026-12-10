"""`pytest` runs the same tests as `python3 tests/test_local.py`; this stops
the shared Spark session when the last one has finished."""

import shutil
import sys


def pytest_sessionfinish(session, exitstatus):
    module = sys.modules.get("test_local")
    if module is not None and getattr(module, "_spark", None) is not None:
        module._spark.stop()
        shutil.rmtree(module._dir, ignore_errors=True)
