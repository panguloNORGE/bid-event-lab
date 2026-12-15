import subprocess
import sys
import time
import uuid

import pytest

SERVICES = ["validator", "activator", "audit_logger"]


@pytest.fixture(scope="session", autouse=True)
def services():
    procs = [subprocess.Popen([sys.executable, "-m", f"lab.{s}"]) for s in SERVICES]
    time.sleep(8)  # let the consumers join their groups
    yield
    for p in procs:
        p.terminate()


@pytest.fixture
def area():
    return f"TEST-{uuid.uuid4().hex[:8]}"