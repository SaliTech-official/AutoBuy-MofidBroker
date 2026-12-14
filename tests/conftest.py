"""Make the repo importable for tests (modules live in mofid/ and agah/)."""

import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for _p in (ROOT, os.path.join(ROOT, "mofid"), os.path.join(ROOT, "agah")):
    if _p not in sys.path:
        sys.path.insert(0, _p)
