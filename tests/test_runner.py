"""Automated Multi-Peer Integration and Verification Test Harness.

Performs complete end-to-end testing P2P system:
1. Prepares test workspace with localhost (127.0.0.1) and unique ports.
2. Seeds source file in seeder peer directory (peer_[seederID]/[FileName]).
3. Concurrently launches all peer processes in background.
4. Monitors execution until all peers complete and exit cleanly.
5. Verifies data integrity: SHA-256 hash comparison across all peers against seed file.
6. Validates log file syntax and coverage for all 11 required log events.
"""

import io
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
from typing import Dict, List, Optional
import zipfile

# Setup imports from src
ROOT_DIR = Path(__file__).resolve().parent.parent
SRC_DIR = ROOT_DIR / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

try:
    from src.file_manager import compute_sha256
    from src.logger import REQUIRED_LOG_PATTERNS
except ImportError:
    from file_manager import compute_sha256
    from logger import REQUIRED_LOG_PATTERNS


def get_source_file(file_name: str, temp_dir: Path) -> Path:
    """Locates or dynamically extracts the source test file."""
    # Check existing paths in project
    for candidate in [
        ROOT_DIR / "peer_1001" / file_name,
        ROOT_DIR / "peer_1006" / file_name,
        ROOT_DIR / file_name,
        temp_dir / file_name,
    ]:
        if candidate.exists() and candidate.is_file():
            return candidate.resolve()

    # Extract dynamically from available zip archives
    for zip_candidate in [
        ROOT_DIR / "docs" / "archives" / "project_config_file_large.zip",
        ROOT_DIR / "docs" / "archives" / "project_config_file_small.zip",
        ROOT_DIR / "project_config_file_large.zip",
        ROOT_DIR / "project_config_file_small.zip",
    ]:
        if zip_candidate.exists():
            with zipfile.ZipFile(zip_candidate, "r") as zf:
                for item in zf.infolist():
                    if item.filename.endswith(file_name) and not item.filename.startswith("__MACOSX"):
                        dest = temp_dir / file_name
                        with zf.open(item) as sf, open(dest, "wb") as df:
                            shutil.copyfileobj(sf, df)
                        return dest.resolve()

    raise FileNotFoundError(f"Could not locate or extract source file: {file_name}")


def run_integration_test(
    test_name: str,
    common_cfg_lines: List[str],
    peer_info_lines: List[str],
    seed_peer_id: int,
    file_name: str,
    timeout_sec: float = 120.0,
) -> bool:
    print(f"\n{'='*70}")
    print(f"STARTING INTEGRATION TEST: {test_name}")
    print(f"{'='*70}\n")

    workspace = (ROOT_DIR / f"test_run_{test_name}").resolve()
    if workspace.exists():
        shutil.rmtree(workspace)
    workspace.mkdir(parents=True)

    # 1. Write Common.cfg
    common_cfg_file = workspace / "Common.cfg"
    with open(common_cfg_file, "w", encoding="utf-8") as f:
        f.write("\n".join(common_cfg_lines) + "\n")

    # 2. Write PeerInfo.cfg
    peer_info_file = workspace / "PeerInfo.cfg"
    with open(peer_info_file, "w", encoding="utf-8") as f:
        f.write("\n".join(peer_info_lines) + "\n")

    # 3. Locate source file and seed into peer_[seed_peer_id]/
    source_file_path = get_source_file(file_name, workspace)
    seeder_dir = workspace / f"peer_{seed_peer_id}"
    seeder_dir.mkdir(parents=True)
    dest_seed = seeder_dir / file_name
    if source_file_path != dest_seed:
        shutil.copy2(source_file_path, dest_seed)

    expected_sha256 = compute_sha256(dest_seed)
    print(f"[Setup] Seeded {file_name} into {seeder_dir}")
    print(f"[Setup] Expected SHA-256: {expected_sha256}")

    # 4. Extract peer IDs from PeerInfo
    peer_ids: List[int] = []
    for line in peer_info_lines:
        line = line.strip()
        if line and not line.startswith("#"):
            peer_ids.append(int(line.split()[0]))

    print(f"[Execution] Launching {len(peer_ids)} peer processes: {peer_ids}")

    processes: Dict[int, subprocess.Popen] = {}
    stdout_files: Dict[int, io.TextIOWrapper] = {}

    for pid in peer_ids:
        out_f = open(workspace / f"stdout_peer_{pid}.log", "w", encoding="utf-8")
        stdout_files[pid] = out_f
        cmd = [
            sys.executable,
            str(ROOT_DIR / "peerProcess.py"),
            str(pid),
            "--config-dir",
            str(workspace),
        ]
        proc = subprocess.Popen(
            cmd,
            cwd=str(workspace),
            stdout=out_f,
            stderr=subprocess.STDOUT,
            text=True,
        )
        processes[pid] = proc
        time.sleep(0.15)  # brief staggering to initialize listening sockets

    # 5. Monitor peer processes until all exit
    start_time = time.time()
    all_exited = False

    while time.time() - start_time < timeout_sec:
        still_running = [pid for pid, proc in processes.items() if proc.poll() is None]
        if not still_running:
            all_exited = True
            break
        time.sleep(0.5)

    duration = time.time() - start_time
    print(f"[Execution] Completed in {duration:.2f} seconds.")

    for f in stdout_files.values():
        try:
            f.flush()
            f.close()
        except Exception:
            pass

    if not all_exited:
        still_running = [pid for pid, proc in processes.items() if proc.poll() is None]
        print(f"[ERROR] Test timed out after {timeout_sec}s! Peers still running: {still_running}", file=sys.stderr)
        for pid in still_running:
            try:
                processes[pid].kill()
            except Exception:
                pass
        return False

    # Check exit codes
    failed_codes = {pid: proc.returncode for pid, proc in processes.items() if proc.returncode != 0}
    if failed_codes:
        print(f"[ERROR] Non-zero exit codes detected: {failed_codes}", file=sys.stderr)
        for pid in failed_codes:
            std_path = workspace / f"stdout_peer_{pid}.log"
            if std_path.exists():
                print(f"--- stdout for peer {pid} ---", file=sys.stderr)
                with open(std_path, "r", encoding="utf-8") as sf:
                    print(sf.read()[-2000:], file=sys.stderr)
        return False

    # 6. Verify Data Integrity
    print(f"\n[Verification] Checking data integrity for all peers...")
    for pid in peer_ids:
        dest_file = workspace / f"peer_{pid}" / file_name
        if not dest_file.exists():
            print(f"[ERROR] Destination file missing for Peer {pid}: {dest_file}", file=sys.stderr)
            return False
        peer_hash = compute_sha256(dest_file)
        if peer_hash != expected_sha256:
            print(f"[ERROR] SHA-256 mismatch for Peer {pid}! Got {peer_hash}, expected {expected_sha256}", file=sys.stderr)
            return False
        print(f"  ✓ Peer {pid}: File matches seed SHA-256 ({peer_hash[:16]}...)")

    print("[SUCCESS] All peer files verified bit-for-bit identical to seed file!")

    # 7. Verify Log Contents
    print(f"\n[Verification] Validating log files and specification patterns...")
    all_logs_text = ""
    for pid in peer_ids:
        log_path = workspace / f"log_peer_{pid}.log"
        if not log_path.exists():
            print(f"[ERROR] Missing log file for Peer {pid}: {log_path}", file=sys.stderr)
            return False
        with open(log_path, "r", encoding="utf-8") as lf:
            content = lf.read()
            all_logs_text += content
        print(f"  ✓ log_peer_{pid}.log exists ({len(content.splitlines())} lines)")

    # Verify coverage of all 11 required event types
    print("\n[Verification] Checking required log event coverage:")
    all_patterns_found = True
    for pattern, description in REQUIRED_LOG_PATTERNS:
        match = re.search(pattern, all_logs_text)
        if match:
            print(f"  ✓ [{description}] found: \"{match.group(0)[:60]}...\"")
        else:
            print(f"  ✗ [{description}] NOT found! Regex: {pattern}", file=sys.stderr)
            all_patterns_found = False

    if not all_patterns_found:
        print("[ERROR] One or more required log patterns were missing!", file=sys.stderr)
        return False

    # Clean up test workspace on success to keep repository clean
    shutil.rmtree(workspace, ignore_errors=True)

    print(f"\n{'='*70}")
    print(f"TEST PASSED: {test_name}")
    print(f"{'='*70}\n")
    return True


def main():
    # 1. Small test: 6 peers on localhost with fast intervals to test protocol dynamics
    common_small = [
        "NumberOfPreferredNeighbors 2",
        "UnchokingInterval 0.1",
        "OptimisticUnchokingInterval 0.2",
        "FileName thefile",
        "FileSize 2167705",
        "PieceSize 16384",
    ]
    peer_info_small = [
        "1001 127.0.0.1 7001 1",
        "1002 127.0.0.1 7002 0",
        "1003 127.0.0.1 7003 0",
        "1004 127.0.0.1 7004 0",
        "1005 127.0.0.1 7005 0",
        "1006 127.0.0.1 7006 0",
    ]

    ok_small = run_integration_test(
        test_name="small_6_peers",
        common_cfg_lines=common_small,
        peer_info_lines=peer_info_small,
        seed_peer_id=1001,
        file_name="thefile",
        timeout_sec=60.0,
    )

    # 2. Large test: 24.3MB tree.jpg with 6 peers on localhost
    common_large = [
        "NumberOfPreferredNeighbors 2",
        "UnchokingInterval 0.2",
        "OptimisticUnchokingInterval 0.4",
        "FileName tree.jpg",
        "FileSize 24301474",
        "PieceSize 16384",
    ]
    peer_info_large = [
        "1001 127.0.0.1 8001 1",
        "1002 127.0.0.1 8002 0",
        "1003 127.0.0.1 8003 0",
        "1004 127.0.0.1 8004 0",
        "1005 127.0.0.1 8005 0",
        "1006 127.0.0.1 8006 0",
    ]

    ok_large = run_integration_test(
        test_name="large_6_peers",
        common_cfg_lines=common_large,
        peer_info_lines=peer_info_large,
        seed_peer_id=1001,
        file_name="tree.jpg",
        timeout_sec=90.0,
    )

    if ok_small and ok_large:
        print("\n" + "=" * 70)
        print("ALL INTEGRATION TEST SUITES PASSED SUCCESSFULLY!")
        print("=" * 70 + "\n")
        return 0
    else:
        print("\n[FAILURE] One or more integration test suites failed.", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
