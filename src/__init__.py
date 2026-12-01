"""BitTorrent-like P2P File Sharing System.

Package providing core networking, protocol framing, choking algorithms,
file slicing/reassembly, and specification-compliant logging.
"""

from .config import CommonConfig, PeerInfo, parse_common_config, parse_peer_info
from .protocol import (
    HANDSHAKE_HEADER,
    HANDSHAKE_TOTAL_LEN,
    MSG_CHOKE,
    MSG_UNCHOKE,
    MSG_INTERESTED,
    MSG_NOT_INTERESTED,
    MSG_HAVE,
    MSG_BITFIELD,
    MSG_REQUEST,
    MSG_PIECE,
    make_handshake,
    parse_handshake,
    encode_message,
    make_bitfield,
    parse_bitfield,
)
from .file_manager import FileManager, compute_sha256
from .logger import PeerLogger, validate_log_file
from .peer import PeerProcess

__all__ = [
    "CommonConfig",
    "PeerInfo",
    "parse_common_config",
    "parse_peer_info",
    "HANDSHAKE_HEADER",
    "HANDSHAKE_TOTAL_LEN",
    "MSG_CHOKE",
    "MSG_UNCHOKE",
    "MSG_INTERESTED",
    "MSG_NOT_INTERESTED",
    "MSG_HAVE",
    "MSG_BITFIELD",
    "MSG_REQUEST",
    "MSG_PIECE",
    "make_handshake",
    "parse_handshake",
    "encode_message",
    "make_bitfield",
    "parse_bitfield",
    "FileManager",
    "compute_sha256",
    "PeerLogger",
    "validate_log_file",
    "PeerProcess",
]
