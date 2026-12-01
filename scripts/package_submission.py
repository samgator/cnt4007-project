#!/usr/bin/env python3
"""Submission packaging tool for BitTorrent-like P2P project.
Usage:
    python scripts/package_submission.py [--tar] [--out filename]
"""

import argparse
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import zipfile

ROOT_DIR = Path(__file__).resolve().parent.parent

# Files and directories to include in submission
INCLUDE_ITEMS = [
    "Common.cfg",
    "PeerInfo.cfg",
    "peerProcess",
    "peerProcess.bat",
    "peerProcess.py",
    "README.md",
    ".gitignore",
    "src",
    "config",
    "scripts",
    "tests",
    "docs",
    "logs",
]

EXCLUDE_PATTERNS = [
    "__pycache__",
    "*.pyc",
    "*.pyo",
    "*.log",
    "test_run_*",
    "*.tmp",
    "*.part",
    ".DS_Store",
    "Thumbs.db",
]


def clean_before_pack():
    print("[1/3] Cleaning bytecode caches and temporary files...")
    subprocess.run([sys.executable, str(ROOT_DIR / "scripts" / "clean.py")], check=True)


def should_exclude(rel_path: Path) -> bool:
    for part in rel_path.parts:
        if part == "__pycache__" or part.startswith("test_run_"):
            return True
    if rel_path.name.endswith(".pyc") or rel_path.name.endswith(".pyo"):
        return True
    if rel_path.name.endswith(".log") and rel_path.name != ".gitkeep":
        return True
    if rel_path.name in [".DS_Store", "Thumbs.db"]:
        return True
    return False


def build_zip(out_path: Path):
    print(f"[2/3] Creating submission zip archive: {out_path.name}...")
    with zipfile.ZipFile(out_path, "w", zipfile.ZIP_DEFLATED) as zf:
        for item_name in INCLUDE_ITEMS:
            item_path = ROOT_DIR / item_name
            if not item_path.exists():
                continue
            if item_path.is_file():
                zf.write(item_path, arcname=item_name)
            elif item_path.is_dir():
                for sub in item_path.rglob("*"):
                    rel = sub.relative_to(ROOT_DIR)
                    if not should_exclude(rel):
                        zf.write(sub, arcname=str(rel))

    size_mb = out_path.stat().st_size / (1024 * 1024)
    print(f"[3/3] Created {out_path.name} ({size_mb:.2f} MB)")


def build_tar(out_path: Path):
    print(f"[2/3] Creating submission tar archive: {out_path.name}...")
    with tarfile.open(out_path, "w:gz") as tf:
        for item_name in INCLUDE_ITEMS:
            item_path = ROOT_DIR / item_name
            if not item_path.exists():
                continue
            if item_path.is_file():
                tf.add(item_path, arcname=item_name)
            elif item_path.is_dir():
                for sub in item_path.rglob("*"):
                    rel = sub.relative_to(ROOT_DIR)
                    if not should_exclude(rel):
                        tf.add(sub, arcname=str(rel))

    size_mb = out_path.stat().st_size / (1024 * 1024)
    print(f"[3/3] Created {out_path.name} ({size_mb:.2f} MB)")


def main():
    parser = argparse.ArgumentParser(description="Package project for submission")
    parser.add_argument("--tar", action="store_true", help="Generate .tar.gz instead of .zip")
    parser.add_argument("--out", type=str, default=None, help="Output archive name")
    args = parser.parse_args()

    clean_before_pack()

    if args.tar:
        out_name = args.out if args.out else "submission.tar.gz"
        out_path = ROOT_DIR / out_name
        build_tar(out_path)
    else:
        out_name = args.out if args.out else "submission.zip"
        out_path = ROOT_DIR / out_name
        build_zip(out_path)

    print("\nSUCCESS: Submission archive is ready for Canvas upload!")


if __name__ == "__main__":
    main()
