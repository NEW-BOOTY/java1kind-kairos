# Copyright © 2026 Devin B. Royal. All Rights Reserved.
"""pytest bootstrap for KAIROS tests.

With pyproject.toml's [tool.pytest.ini_options] pythonpath = ["."], pytest
adds the KAIROS root to sys.path automatically, so durable_state,
kairos_supervisor, and kairos_status are importable without any manual
path manipulation. This file is kept as a belt-and-suspenders guard for
editors and test runners that don't process pyproject.toml.
"""
import os
import sys
from pathlib import Path

_root = Path(__file__).resolve().parent   # the KAIROS directory
if str(_root) not in sys.path:
    sys.path.insert(0, str(_root))
