"""Core BitTorrent-like Peer engine implementing networking, choking, and file transfer.

Features:
- Asyncio event loop with multi-connection management.
- Concurrent client connection initiation to all peers appearing before it in PeerInfo.cfg.
- Server listener for incoming connections from peers appearing after it.
- Full 32-byte handshake exchange and bitfield synchronization.
- Periodic preferred neighbors selection with random tie-breaking.
- Periodic optimistic unchoking among choked, interested peers.
- Sequential lockstep piece requesting (no pipelining) with race-condition handling.
- Graceful network-wide completion detection and process termination.
"""

import asyncio
from pathlib import Path
import random
import struct
from typing import Dict, List, Optional, Set, Union

try:
    from .config import CommonConfig, PeerInfo
    from .file_manager import FileManager
    from .logger import PeerLogger
    from .protocol import (
        HANDSHAKE_HEADER,
        MSG_BITFIELD,
        MSG_CHOKE,
        MSG_HAVE,
        MSG_INTERESTED,
        MSG_NOT_INTERESTED,
        MSG_PIECE,
        MSG_REQUEST,
        MSG_UNCHOKE,
        encode_message,
        make_bitfield,
        make_bitfield_msg,
        make_choke,
        make_handshake,
        make_have,
        make_interested,
        make_not_interested,
        make_piece,
        make_request,
        make_unchoke,
        parse_bitfield,
        parse_handshake,
    )
except ImportError:
    from config import CommonConfig, PeerInfo
    from file_manager import FileManager
    from logger import PeerLogger
    from protocol import (
        HANDSHAKE_HEADER,
        MSG_BITFIELD,
        MSG_CHOKE,
        MSG_HAVE,
        MSG_INTERESTED,
        MSG_NOT_INTERESTED,
        MSG_PIECE,
        MSG_REQUEST,
        MSG_UNCHOKE,
        encode_message,
        make_bitfield,
        make_bitfield_msg,
        make_choke,
        make_handshake,
        make_have,
        make_interested,
        make_not_interested,
        make_piece,
        make_request,
        make_unchoke,
        parse_bitfield,
        parse_handshake,
    )


class PeerProcess:
    """Represents an active peer node in the P2P file sharing mesh."""

    def __init__(
        self,
        peer_id: int,
        common_cfg: CommonConfig,
        peer_info_list: List[PeerInfo],
        base_dir: Union[str, Path] = ".",
        log_dir: Optional[Union[str, Path]] = None,
        verbose: bool = False,
    ):
        self.peer_id = peer_id
        self.common_cfg = common_cfg
        self.peer_info_list = peer_info_list
        self.base_dir = Path(base_dir).resolve()
        self.verbose = verbose

        # Locate own peer info
        self.my_info: Optional[PeerInfo] = None
        self.my_index = -1
        for idx, info in enumerate(self.peer_info_list):
            if info.peer_id == self.peer_id:
                self.my_info = info
                self.my_index = idx
                break

        if self.my_info is None:
            raise ValueError(f"Peer ID {self.peer_id} not found in PeerInfo.cfg")

        # Partition peers according to sequential startup topology
        self.prior_peers = self.peer_info_list[: self.my_index]
        self.subsequent_peers = self.peer_info_list[self.my_index + 1 :]
        self.all_peer_ids: Set[int] = {p.peer_id for p in self.peer_info_list}

        # Initialize logging and storage
        target_log_dir = log_dir if log_dir is not None else self.base_dir
        self.logger = PeerLogger(self.peer_id, log_dir=target_log_dir, verbose=self.verbose)
        self.file_manager = FileManager(self.peer_id, self.common_cfg, base_dir=self.base_dir)
        self.file_manager.initialize_storage(self.my_info.has_file)

        # Local pieces state
        if self.my_info.has_file:
            self.my_pieces: Set[int] = set(range(self.common_cfg.num_pieces))
        else:
            self.my_pieces: Set[int] = set()

        # Connected neighbor states
        self.connected_peers: Set[int] = set()
        self.peer_outboxes: Dict[int, asyncio.Queue] = {}
        self.peer_writers: Dict[int, asyncio.StreamWriter] = {}
        self.peer_pieces: Dict[int, Set[int]] = {}
        for p in self.peer_info_list:
            if p.peer_id != self.peer_id:
                # Pre-initialize seeder peers as having full pieces if configured
                self.peer_pieces[p.peer_id] = (
                    set(range(self.common_cfg.num_pieces)) if p.has_file else set()
                )

        # Choking and interest state
        self.am_choking: Dict[int, bool] = {}
        self.peer_choking_me: Dict[int, bool] = {}
        self.am_interested: Dict[int, bool] = {}
        self.peer_interested: Dict[int, bool] = {}
        self.downloaded_bytes_in_interval: Dict[int, int] = {}

        # Piece requesting state
        self.pending_pieces: Set[int] = set()
        self.neighbor_pending_piece: Dict[int, Optional[int]] = {}

        # Periodic choking state
        self.current_preferred: List[int] = []
        self.current_optimistic: Optional[int] = None

        # Lifecycle and background tasks
        self.stop_event = asyncio.Event()
        self.server: Optional[asyncio.Server] = None
        self.background_tasks: List[asyncio.Task] = []
        self.is_terminating = False

    async def start(self) -> None:
        """Starts listening server, connects to prior peers, and runs timers."""
        # 1. Start listening server
        listen_host = "0.0.0.0"
        self.server = await asyncio.start_server(
            self._handle_incoming_connection,
            listen_host,
            self.my_info.port,
            reuse_address=True,
        )
        print(f"[{self.peer_id}] Server listening on {listen_host}:{self.my_info.port}", flush=True)

        # 2. Concurrently initiate TCP connections to all peers listed before it
        for target in self.prior_peers:
            task = asyncio.create_task(self._connect_to_prior_peer(target))
            self.background_tasks.append(task)

        # 3. Start periodic timer tasks
        self.background_tasks.append(asyncio.create_task(self._unchoking_interval_loop()))
        self.background_tasks.append(asyncio.create_task(self._optimistic_unchoking_loop()))

        # Check initial termination condition in case single peer or test config
        self._check_network_termination()

        # Wait until termination condition triggers
        await self.stop_event.wait()
        await self._shutdown()

    async def _send_msg(self, peer_id: int, message: bytes) -> None:
        """Enqueues a message into the peer's dedicated outbox."""
        if peer_id in self.peer_outboxes:
            await self.peer_outboxes[peer_id].put(message)

    async def _peer_writer_loop(
        self, peer_id: int, writer: asyncio.StreamWriter, outbox: asyncio.Queue
    ) -> None:
        """Dedicated writer task for a single peer connection."""
        try:
            while True:
                msg = await outbox.get()
                if msg is None:
                    outbox.task_done()
                    break
                writer.write(msg)
                await writer.drain()
                outbox.task_done()
        except (ConnectionError, asyncio.CancelledError):
            pass
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    async def _connect_to_prior_peer(self, target: PeerInfo) -> None:
        """Retries connecting to a prior peer until successful or terminated."""
        while not self.stop_event.is_set():
            try:
                reader, writer = await asyncio.open_connection(target.hostname, target.port)

                # Send 32-byte handshake
                handshake_out = make_handshake(self.peer_id)
                writer.write(handshake_out)
                await writer.drain()

                # Read 32-byte handshake
                handshake_in = await reader.readexactly(32)
                valid, remote_id = parse_handshake(handshake_in)
                if not valid or remote_id != target.peer_id:
                    writer.close()
                    await writer.wait_closed()
                    await asyncio.sleep(0.3)
                    continue

                # Log connection initiated
                self.logger.log_connection_made(target.peer_id)

                # Send bitfield if local peer has any pieces
                if self.my_pieces:
                    bf_bytes = make_bitfield(self.my_pieces, self.common_cfg.num_pieces)
                    writer.write(encode_message(MSG_BITFIELD, bf_bytes))
                    await writer.drain()

                # Run reader and writer
                await self._run_peer_session(target.peer_id, reader, writer)
                break
            except (ConnectionRefusedError, OSError, asyncio.IncompleteReadError):
                if self.stop_event.is_set():
                    break
                await asyncio.sleep(0.3)

    async def _handle_incoming_connection(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        """Handles an incoming TCP connection accepted by the server."""
        try:
            # Read 32-byte handshake
            handshake_in = await reader.readexactly(32)
            valid, remote_id = parse_handshake(handshake_in)
            if not valid or remote_id not in self.all_peer_ids:
                writer.close()
                await writer.wait_closed()
                return

            # Send 32-byte handshake back
            handshake_out = make_handshake(self.peer_id)
            writer.write(handshake_out)
            await writer.drain()

            # Log connection received
            self.logger.log_connection_received(remote_id)

            # Send bitfield if local peer has pieces
            if self.my_pieces:
                bf_bytes = make_bitfield(self.my_pieces, self.common_cfg.num_pieces)
                writer.write(encode_message(MSG_BITFIELD, bf_bytes))
                await writer.drain()

            # Run peer session
            await self._run_peer_session(remote_id, reader, writer)
        except Exception as e:
            print(f"[{self.peer_id}] Incoming connection exception: {type(e)} {e}", flush=True)
            import traceback
            traceback.print_exc()
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    async def _run_peer_session(
        self, peer_id: int, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        """Manages the full lifecycle of a peer session."""
        self.connected_peers.add(peer_id)
        self.peer_writers[peer_id] = writer
        self.am_choking[peer_id] = True
        self.peer_choking_me[peer_id] = True
        self.am_interested[peer_id] = False
        self.peer_interested[peer_id] = False
        self.neighbor_pending_piece[peer_id] = None
        self.downloaded_bytes_in_interval[peer_id] = 0

        outbox = asyncio.Queue()
        self.peer_outboxes[peer_id] = outbox
        writer_task = asyncio.create_task(self._peer_writer_loop(peer_id, writer, outbox))
        self.background_tasks.append(writer_task)

        try:
            while not self.stop_event.is_set():
                # Read 4-byte message length
                length_bytes = await reader.readexactly(4)
                length = struct.unpack(">I", length_bytes)[0]
                if length == 0:
                    continue

                # Read length bytes (1-byte type + payload)
                payload_with_type = await reader.readexactly(length)
                msg_type = payload_with_type[0]
                payload = payload_with_type[1:]

                await self._process_message(peer_id, msg_type, payload)
        except (asyncio.IncompleteReadError, ConnectionError, asyncio.CancelledError):
            pass
        except Exception as e:
            if not self.stop_event.is_set() and not self.is_terminating:
                print(f"[{self.peer_id}] Session exception with {peer_id}: {type(e)} {e}", flush=True)
                import traceback
                traceback.print_exc()
        finally:
            # Clean up connection
            self.connected_peers.discard(peer_id)
            if self.neighbor_pending_piece.get(peer_id) is not None:
                freed = self.neighbor_pending_piece[peer_id]
                self.pending_pieces.discard(freed)
                self.neighbor_pending_piece[peer_id] = None
                # Release unblocked pieces to other active unchoked neighbors
                for other_id in list(self.connected_peers):
                    await self._try_send_request(other_id)

            await outbox.put(None)
            self.peer_outboxes.pop(peer_id, None)
            self.peer_writers.pop(peer_id, None)

    async def _process_message(self, peer_id: int, msg_type: int, payload: bytes) -> None:
        """Processes a single incoming wire protocol message."""
        if msg_type == MSG_CHOKE:
            self.peer_choking_me[peer_id] = True
            self.logger.log_choked_by(peer_id)
            # Reset pending status for the piece requested from this neighbor
            freed = self.neighbor_pending_piece.get(peer_id)
            if freed is not None:
                self.pending_pieces.discard(freed)
                self.neighbor_pending_piece[peer_id] = None
                # Try requesting freed pieces from other unchoking neighbors
                for other_id in list(self.connected_peers):
                    await self._try_send_request(other_id)

        elif msg_type == MSG_UNCHOKE:
            self.peer_choking_me[peer_id] = False
            self.logger.log_unchoked_by(peer_id)
            await self._try_send_request(peer_id)

        elif msg_type == MSG_INTERESTED:
            self.logger.log_receive_interested(peer_id)
            self.peer_interested[peer_id] = True

        elif msg_type == MSG_NOT_INTERESTED:
            self.logger.log_receive_not_interested(peer_id)
            self.peer_interested[peer_id] = False

        elif msg_type == MSG_HAVE:
            piece_idx = struct.unpack(">I", payload)[0]
            self.logger.log_receive_have(peer_id, piece_idx)
            if peer_id not in self.peer_pieces:
                self.peer_pieces[peer_id] = set()
            self.peer_pieces[peer_id].add(piece_idx)

            # Update interest if needed
            if piece_idx not in self.my_pieces and not self.am_interested.get(peer_id, False):
                self.am_interested[peer_id] = True
                await self._send_msg(peer_id, make_interested())

            self._check_network_termination()
            await self._try_send_request(peer_id)

        elif msg_type == MSG_BITFIELD:
            remote_pieces = parse_bitfield(payload, self.common_cfg.num_pieces)
            self.peer_pieces[peer_id] = remote_pieces

            # Determine initial interest strictly based on received bitfield
            needed = remote_pieces - self.my_pieces
            if needed:
                self.am_interested[peer_id] = True
                await self._send_msg(peer_id, make_interested())
            else:
                self.am_interested[peer_id] = False
                await self._send_msg(peer_id, make_not_interested())

            self._check_network_termination()

        elif msg_type == MSG_REQUEST:
            piece_idx = struct.unpack(">I", payload)[0]
            # Respond with piece ONLY if unchoked and piece is possessed
            if not self.am_choking.get(peer_id, True) and piece_idx in self.my_pieces:
                data = self.file_manager.get_piece(piece_idx)
                if data is not None:
                    await self._send_msg(peer_id, make_piece(piece_idx, data))

        elif msg_type == MSG_PIECE:
            piece_idx = struct.unpack(">I", payload[:4])[0]
            piece_data = payload[4:]

            # Track download rate
            self.downloaded_bytes_in_interval[peer_id] = (
                self.downloaded_bytes_in_interval.get(peer_id, 0) + len(piece_data)
            )

            # Clear pending status for this connection
            if self.neighbor_pending_piece.get(peer_id) == piece_idx:
                self.neighbor_pending_piece[peer_id] = None
            self.pending_pieces.discard(piece_idx)

            # Store downloaded piece
            is_new = self.file_manager.store_piece(piece_idx, piece_data)
            if is_new:
                self.my_pieces.add(piece_idx)
                self.logger.log_downloaded_piece(peer_id, piece_idx, len(self.my_pieces))

                # Broadcast 'have' to ALL connected neighbors
                have_msg = make_have(piece_idx)
                for other_id in list(self.connected_peers):
                    await self._send_msg(other_id, have_msg)

                # Check if download is complete
                if len(self.my_pieces) == self.common_cfg.num_pieces:
                    self.file_manager.assemble_and_save_file()
                    self.logger.log_download_complete()

                # Re-evaluate interest in all neighbors
                for other_id in list(self.connected_peers):
                    if self.am_interested.get(other_id, False):
                        remaining_needed = self.peer_pieces.get(other_id, set()) - self.my_pieces
                        if not remaining_needed:
                            self.am_interested[other_id] = False
                            await self._send_msg(other_id, make_not_interested())

                self._check_network_termination()

            # Sequential lockstep: immediately request the next piece
            await self._try_send_request(peer_id)

    async def _try_send_request(self, neighbor_id: int) -> None:
        """Selects a piece randomly among pieces the neighbor has and requests it."""
        if self.stop_event.is_set():
            return
        if neighbor_id not in self.connected_peers:
            return
        if self.peer_choking_me.get(neighbor_id, True):
            return
        if self.neighbor_pending_piece.get(neighbor_id) is not None:
            # One piece requested at a time per peer (sequential lockstep, no pipelining)
            return

        neighbor_has = self.peer_pieces.get(neighbor_id, set())
        candidates = (neighbor_has - self.my_pieces) - self.pending_pieces
        if not candidates:
            return

        chosen_piece = random.choice(list(candidates))
        self.pending_pieces.add(chosen_piece)
        self.neighbor_pending_piece[neighbor_id] = chosen_piece
        await self._send_msg(neighbor_id, make_request(chosen_piece))

    async def _unchoking_interval_loop(self) -> None:
        """Periodically reselects preferred neighbors every UnchokingInterval seconds."""
        while not self.stop_event.is_set():
            await asyncio.sleep(self.common_cfg.unchoking_interval)
            if self.stop_event.is_set():
                break

            candidates = [p for p in self.connected_peers if self.peer_interested.get(p, False)]
            if not candidates:
                new_preferred = []
            else:
                if len(self.my_pieces) == self.common_cfg.num_pieces:
                    # Random selection among interested peers if file is complete
                    k = min(self.common_cfg.num_preferred_neighbors, len(candidates))
                    new_preferred = random.sample(candidates, k)
                else:
                    # Highest download rate, breaking ties randomly
                    random.shuffle(candidates)
                    candidates.sort(
                        key=lambda p: self.downloaded_bytes_in_interval.get(p, 0),
                        reverse=True,
                    )
                    new_preferred = candidates[: self.common_cfg.num_preferred_neighbors]

            # Reset rate measurements for next interval
            self.downloaded_bytes_in_interval.clear()

            # Log preferred neighbors change
            if new_preferred:
                self.logger.log_change_preferred_neighbors(new_preferred)

            self.current_preferred.clear()
            self.current_preferred.extend(new_preferred)

            # Determine who should be unchoked
            unchoked_set = set(new_preferred)
            if self.current_optimistic is not None and self.current_optimistic in self.connected_peers:
                unchoked_set.add(self.current_optimistic)

            # Send unchoke / choke messages
            for p in list(self.connected_peers):
                if p in unchoked_set:
                    if self.am_choking.get(p, True):
                        self.am_choking[p] = False
                        await self._send_msg(p, make_unchoke())
                else:
                    if not self.am_choking.get(p, True):
                        self.am_choking[p] = True
                        await self._send_msg(p, make_choke())

    async def _optimistic_unchoking_loop(self) -> None:
        """Periodically selects 1 choked but interested neighbor every OptimisticUnchokingInterval."""
        while not self.stop_event.is_set():
            await asyncio.sleep(self.common_cfg.optimistic_unchoking_interval)
            if self.stop_event.is_set():
                break

            candidates = [
                p
                for p in self.connected_peers
                if self.am_choking.get(p, True) and self.peer_interested.get(p, False)
            ]
            if not candidates:
                continue

            new_opt = random.choice(candidates)
            old_opt = self.current_optimistic
            self.current_optimistic = new_opt

            self.logger.log_change_optimistic_unchoked(new_opt)

            # Unchoke newly selected optimistic neighbor
            if self.am_choking.get(new_opt, True):
                self.am_choking[new_opt] = False
                await self._send_msg(new_opt, make_unchoke())

            # Choke old optimistic neighbor if it is no longer optimistic and not preferred
            if (
                old_opt is not None
                and old_opt != new_opt
                and old_opt not in self.current_preferred
                and old_opt in self.connected_peers
            ):
                if not self.am_choking.get(old_opt, True):
                    self.am_choking[old_opt] = True
                    await self._send_msg(old_opt, make_choke())

    def _check_network_termination(self) -> None:
        """Checks if all peers in the network possess 100% of the pieces."""
        if self.is_terminating or self.stop_event.is_set():
            return

        # Check self completion
        if len(self.my_pieces) != self.common_cfg.num_pieces:
            return

        # Check all other peers completion
        for pid in self.all_peer_ids:
            if pid == self.peer_id:
                continue
            if len(self.peer_pieces.get(pid, set())) != self.common_cfg.num_pieces:
                return

        # All peers in the network have completed the file
        self.is_terminating = True
        print(f"[{self.peer_id}] All peers complete. Scheduling graceful termination...", flush=True)
        asyncio.create_task(self._trigger_shutdown_after_grace())

    async def _trigger_shutdown_after_grace(self) -> None:
        """Waits a grace period to ensure all in-flight messages and logs are flushed."""
        # 2.0s grace period allows pending have broadcasts and final logs to complete
        await asyncio.sleep(2.0)
        self.stop_event.set()

    async def _shutdown(self) -> None:
        """Gracefully closes server, sockets, flushes queues, and terminates logger."""
        print(f"[{self.peer_id}] Gracefully shutting down peer process...", flush=True)

        if self.server:
            self.server.close()
            await self.server.wait_closed()

        for outbox in self.peer_outboxes.values():
            await outbox.put(None)

        for writer in list(self.peer_writers.values()):
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

        for task in self.background_tasks:
            if not task.done():
                task.cancel()

        self.logger.close()
        print(f"[{self.peer_id}] Peer process cleanly terminated.", flush=True)
