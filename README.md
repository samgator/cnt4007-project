# CNT4007 P2P File Sharing Project (BitTorrent)

A BitTorrent-like peer-to-peer (P2P) file sharing protocol implementation in Python for UF CNT4007.

## Team Members
- **Sam Morsics** - UFID: 85201061
- **Bora Turkmen** - UFID: 25221169
- **Jayden Ollis** - UFID: 61598910

## Project Structure
```text
.
├── peerProcess.py             # Root CLI entry point
├── Common.cfg                 # Active Common configuration file
├── PeerInfo.cfg               # Active PeerInfo topology file
├── README.md                  # Team and project documentation
├── .gitignore                 # Python bytecode and temporary log ignore rules
├── src/                       # Core protocol and networking source code
│   ├── __init__.py            # Package exports
│   ├── config.py              # Dynamic configuration parser
│   ├── file_manager.py        # File slicing, storage, and SHA-256 verification
│   ├── logger.py              # Specification event logger
│   ├── peer.py                # Asynchronous network engine & P2P protocol state machine
│   └── protocol.py            # 32-byte handshake, wire framing, bitfield
├── config/                    # Configuration files and topologies
│   ├── Common.cfg
│   └── PeerInfo.cfg
├── docs/                      # Course specifications and reference documents
│   ├── project description-v1.pdf
│   ├── project logistics-v1.pdf
│   ├── Sample Client.java
│   ├── Sample Server.java
│   └── archives/              # Sample config and asset archives
├── scripts/                   # Operational and utility scripts
│   ├── clean.py               # Cross-platform repository cleanup utility
│   ├── package_submission.py  # Submission archive packager
│   └── run_tests.py           # Unit and integration test runner
└── tests/                     # Test suites
    ├── test_runner.py         # Multi-peer integration test harness
    └── test_units.py          # Unit tests for protocol, config, and bitfield
```

## Getting Started

### Prerequisites
- Python 3.14 (tested on Python 3.14 across macOS and Windows; uses standard library modules: `asyncio`, `struct`, `socket`, `pathlib`).

## How to Run the Program

Run a peer process directly with Python using its Peer ID from `PeerInfo.cfg`:

```bash
# Linux / macOS
python3 peerProcess.py <peerID>

# Windows
python peerProcess.py <peerID>
```

### Optional Command-Line Arguments
```text
positional arguments:
  peer_id               Peer ID as defined in PeerInfo.cfg

options:
  -h, --help            Show help message and exit
  --config-dir DIR      Directory containing Common.cfg and PeerInfo.cfg (default: current directory, fallback to config/)
  --common-cfg FILE     Custom path to Common.cfg
  --peer-info-cfg FILE  Custom path to PeerInfo.cfg
  --log-dir DIR         Directory to write log files into (default: current directory)
  --verbose, -v         Enable verbose stdout logging
```

### Running Across Multiple Machines
Peers bind to `0.0.0.0:<port>` and connect to the hostnames/IPs listed in `PeerInfo.cfg`, so the swarm can run across separate machines (LAN, campus network, UF VPN, or Tailscale):
- Place identical `Common.cfg` and `PeerInfo.cfg` files on each host, using each machine's reachable IP/hostname and open port.
- Ensure the seed file exists in `peer_<peerID>/` on the seeder host(s) (or in `docs/archives/` for automatic extraction) and allow Python through each host's firewall.
- Start `python3 peerProcess.py <peerID>` (or `python peerProcess.py <peerID>` on Windows) on each respective machine.

## Running Tests

Run the unit tests and multi-peer integration suite:
```bash
python3 scripts/run_tests.py
```

Or run unit tests only:
```bash
python3 -m unittest discover tests/
```
