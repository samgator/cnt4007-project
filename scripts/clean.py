#!/usr/bin/env python3
"""Cross-platform cleanup script.

Usage:
    python scripts/clean.py
"""

from pathlib import Path
import shutil
import sys

ROOT_DIR = Path(__file__).resolve().parent.parent

print("=== Cleaning Repository ===")

# 1. Bytecode caches
print("Removing bytecode caches...")
for p in ROOT_DIR.rglob("__pycache__"):
    if p.is_dir():
        shutil.rmtree(p, ignore_errors=True)
for p in ROOT_DIR.rglob("*.py[cod]"):
    p.unlink(missing_ok=True)

# 2. Test workspaces
print("Removing test run workspaces...")
for p in ROOT_DIR.glob("test_run_*"):
    if p.is_dir():
        shutil.rmtree(p, ignore_errors=True)

# 3. Log files
print("Removing runtime log files...")
for p in ROOT_DIR.glob("*.log"):
    p.unlink(missing_ok=True)
logs_dir = ROOT_DIR / "logs"
if logs_dir.is_dir():
    for p in logs_dir.glob("*.log"):
        p.unlink(missing_ok=True)
else:
    logs_dir.mkdir(parents=True, exist_ok=True)
(logs_dir / ".gitkeep").touch(exist_ok=True)

# 4. Assembly files
print("Removing temporary files...")
for p in ROOT_DIR.glob("peer_*/*.tmp"):
    p.unlink(missing_ok=True)
for p in ROOT_DIR.glob("peer_*/*.part"):
    p.unlink(missing_ok=True)

# 5. Reset leechers according to PeerInfo.cfg
peer_info = ROOT_DIR / "PeerInfo.cfg"
if peer_info.is_file():
    print("Resetting leecher directories...")
    with open(peer_info, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            parts = line.split()
            if len(parts) >= 4 and parts[3] == "0":
                pid = parts[0]
                pdir = ROOT_DIR / f"peer_{pid}"
                if pdir.is_dir():
                    for item in pdir.iterdir():
                        if item.is_file():
                            item.unlink(missing_ok=True)
                        elif item.is_dir():
                            shutil.rmtree(item, ignore_errors=True)

print("Repository cleanup complete!")
