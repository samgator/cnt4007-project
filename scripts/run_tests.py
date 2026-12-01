#!/usr/bin/env python3
"""Cross-platform test runner (works on Windows, Linux, and macOS).
Usage:
    python scripts/run_tests.py
"""

from pathlib import Path
import subprocess
import sys

ROOT_DIR = Path(__file__).resolve().parent.parent

print("=" * 70)
print("RUNNING UNIT TESTS")
print("=" * 70)
unit_res = subprocess.run([sys.executable, "-m", "unittest", "tests/test_units.py"], cwd=str(ROOT_DIR))
if unit_res.returncode != 0:
    print("\n[ERROR] Unit tests failed!", file=sys.stderr)
    sys.exit(unit_res.returncode)

print("\n" + "=" * 70)
print("RUNNING MULTI-PEER INTEGRATION TESTS")
print("=" * 70)
integ_res = subprocess.run([sys.executable, "tests/test_runner.py"], cwd=str(ROOT_DIR))
if integ_res.returncode != 0:
    print("\n[ERROR] Integration tests failed!", file=sys.stderr)
    sys.exit(integ_res.returncode)

print("\n" + "=" * 70)
print("ALL TESTS PASSED SUCCESSFULLY!")
print("=" * 70)
