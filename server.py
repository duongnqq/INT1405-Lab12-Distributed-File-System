import hashlib
import json
import os
import socket
import sys
import threading
from typing import Dict, List, Optional, Union
import config

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")


class DataNodeManager:
    """Manages simulated DataNode storage directories on disk (byte-level chunks)."""

    def __init__(
        self,
        base_dir: str = config.BASE_STORAGE_DIR,
        node_names: List[str] = config.DATANODE_NAMES,
    ):
        self.base_dir = base_dir
        self.node_names = list(node_names)
        self.active_nodes: Dict[str, bool] = {name: True for name in self.node_names}
        self.init_directories()

    def init_directories(self):
        """Ensure datanode storage directories exist."""
        os.makedirs(self.base_dir, exist_ok=True)
        for name in self.node_names:
            os.makedirs(self.get_node_dir(name), exist_ok=True)

    def reset_storage(self):
        """Clean chunk files inside DataNode directories (safe for OneDrive-synced folders)."""
        self.init_directories()
        for name in self.node_names:
            node_dir = self.get_node_dir(name)
            if os.path.exists(node_dir):
                for entry in os.listdir(node_dir):
                    fp = os.path.join(node_dir, entry)
                    if os.path.isfile(fp):
                        os.remove(fp)
        self.active_nodes = {name: True for name in self.node_names}

    def get_node_dir(self, node_name: str) -> str:
        return os.path.join(self.base_dir, node_name.lower())

    def write_chunk(self, node_name: str, chunk_id: int, data: bytes) -> bool:
        if not self.active_nodes.get(node_name, False):
            return False
        chunk_file = os.path.join(self.get_node_dir(node_name), f"chunk_{chunk_id}.dat")
        with open(chunk_file, "wb") as f:
            f.write(data)
        return True

    def read_chunk(self, node_name: str, chunk_id: int) -> Optional[bytes]:
        if not self.active_nodes.get(node_name, False):
            return None
        chunk_file = os.path.join(self.get_node_dir(node_name), f"chunk_{chunk_id}.dat")
        if not os.path.exists(chunk_file):
            return None
        with open(chunk_file, "rb") as f:
            return f.read()

    def copy_chunk(self, src_node: str, dst_node: str, chunk_id: int) -> bool:
        data = self.read_chunk(src_node, chunk_id)
        if data is None:
            return False
        return self.write_chunk(dst_node, chunk_id, data)


class HDFSMaster:
    """HDFS Master managing UTF-8 byte chunk slicing, 2x replication, and fault recovery."""

    def __init__(self, datanode_mgr: DataNodeManager):
        self.datanode_mgr = datanode_mgr
        # chunk_id -> list of active node_names hosting replicas
        self.chunk_locations: Dict[int, List[str]] = {}
        self.next_chunk_id = 104  # Matches Chunk 104 in Lecture 12 Slide 39 trace
        self.lock = threading.Lock()

    def get_alive_datanodes(self) -> List[str]:
        return [node for node, active in self.datanode_mgr.active_nodes.items() if active]

    def slice_data(
        self, data: Union[str, bytes], chunk_size: int = config.CHUNK_SIZE
    ) -> List[bytes]:
        """Slice raw UTF-8 encoded data into fixed-size byte chunks."""
        raw = data.encode("utf-8") if isinstance(data, str) else data
        if not raw:
            return [b""]
        return [raw[i : i + chunk_size] for i in range(0, len(raw), chunk_size)]

    def allocate_and_store_chunks(
        self, data: Union[str, bytes], forced_chunk_ids: Optional[List[int]] = None
    ) -> List[int]:
        """Store data chunks with 2x replication across active DataNodes."""
        with self.lock:
            slices = self.slice_data(data)
            allocated_chunk_ids: List[int] = []
            alive_nodes = self.get_alive_datanodes()
            if len(alive_nodes) < config.REPLICATION_FACTOR:
                raise RuntimeError(
                    f"Not enough active DataNodes ({len(alive_nodes)}) "
                    f"for {config.REPLICATION_FACTOR}x replication"
                )

            for idx, chunk_bytes in enumerate(slices):
                if forced_chunk_ids and idx < len(forced_chunk_ids):
                    cid = forced_chunk_ids[idx]
                else:
                    cid = self.next_chunk_id
                if cid >= self.next_chunk_id:
                    self.next_chunk_id = cid + 1

                allocated_chunk_ids.append(cid)
                chosen_nodes = alive_nodes[: config.REPLICATION_FACTOR]
                for node in chosen_nodes:
                    self.datanode_mgr.write_chunk(node, cid, chunk_bytes)
                self.chunk_locations[cid] = list(chosen_nodes)

            return allocated_chunk_ids

    def read_file_chunks(self, chunk_ids: List[int]) -> str:
        """Read all byte chunks from surviving replicas and reassemble UTF-8 text."""
        with self.lock:
            result_parts: List[bytes] = []
            for cid in chunk_ids:
                locations = self.chunk_locations.get(cid, [])
                content: Optional[bytes] = None
                for node in locations:
                    if self.datanode_mgr.active_nodes.get(node, False):
                        content = self.datanode_mgr.read_chunk(node, cid)
                        if content is not None:
                            break
                if content is None:
                    raise IOError(f"Chunk {cid} is unavailable from all replicas!")
                result_parts.append(content)
            return b"".join(result_parts).decode("utf-8")

    def remove_unused_chunks(self, old_chunk_ids: List[int], referenced_chunk_ids: set):
        """Remove unreferenced chunk metadata and files left over after file shrink/overwrite."""
        with self.lock:
            for cid in old_chunk_ids:
                if cid in referenced_chunk_ids:
                    continue
                locations = self.chunk_locations.pop(cid, [])
                for node in locations:
                    fp = os.path.join(self.datanode_mgr.get_node_dir(node), f"chunk_{cid}.dat")
                    if os.path.isfile(fp):
                        os.remove(fp)

    def handle_datanode_failure(self, failed_node: str) -> List[dict]:
        """Mark DataNode offline and auto-restore 2x replication on surviving healthy nodes."""
        with self.lock:
            if failed_node not in self.datanode_mgr.active_nodes:
                raise ValueError(f"Unknown DataNode: {failed_node}")
            if not self.datanode_mgr.active_nodes[failed_node]:
                return []

            recovery_logs: List[dict] = []
            self.datanode_mgr.active_nodes[failed_node] = False

            for cid, replicas in list(self.chunk_locations.items()):
                if failed_node not in replicas:
                    continue

                surviving_replicas = [
                    r for r in replicas if self.datanode_mgr.active_nodes.get(r, False)
                ]
                if not surviving_replicas:
                    self.chunk_locations[cid] = []
                    msg = f"[HDFS_MASTER] CRITICAL: Chunk {cid} lost all replicas after {failed_node} failed!"
                    print(msg, flush=True)
                    recovery_logs.append(
                        {"chunk_id": cid, "failed_node": failed_node, "target_node": None, "log": msg}
                    )
                    continue

                self.chunk_locations[cid] = list(surviving_replicas)
                if len(surviving_replicas) < config.REPLICATION_FACTOR:
                    candidates = [
                        n for n in self.get_alive_datanodes() if n not in surviving_replicas
                    ]
                    if not candidates:
                        msg = (
                            f"[HDFS_MASTER] Warning: No healthy standby DataNode to "
                            f"re-replicate Chunk {cid}!"
                        )
                        print(msg, flush=True)
                        recovery_logs.append(
                            {"chunk_id": cid, "failed_node": failed_node, "target_node": None, "log": msg}
                        )
                        continue

                    source_node = surviving_replicas[0]
                    target_node = candidates[0]
                    if self.datanode_mgr.copy_chunk(source_node, target_node, cid):
                        self.chunk_locations[cid] = surviving_replicas + [target_node]
                        log_msg = (
                            f"[HDFS_MASTER] {failed_node} failed! Re-replicating "
                            f"Chunk {cid} to {target_node} ({config.REPLICATION_FACTOR}x restored)."
                        )
                        print(log_msg, flush=True)
                        recovery_logs.append(
                            {
                                "chunk_id": cid,
                                "failed_node": failed_node,
                                "target_node": target_node,
                                "log": log_msg,
                            }
                        )

            return recovery_logs


class VFSServer:
    """
    VFS & Metadata Manager (NFS Server)
    Handles opaque File Handle generation (volume_id, inode, generation),
    VFS lookup table, Close-to-Open mtime metadata, and HDFS chunk coordination.
    """

    def __init__(self):
        self.datanode_mgr = DataNodeManager()
        self.hdfs_master = HDFSMaster(self.datanode_mgr)
        # vfs_table: path -> opaque file_handle
        self.vfs_table: Dict[str, str] = {}
        # metadata_table: file_handle -> {path, volume_id, inode, generation, mtime, size, chunks}
        self.metadata_table: Dict[str, dict] = {}
        self.volume_id = 1
        self.next_inode = 1001
        self.lock = threading.Lock()
        self.init_default_filesystem()

    def generate_file_handle(self, path: str, inode: int, generation: int = 1) -> str:
        """
        Generate an opaque NFS File Handle derived from (volume_id, inode, generation).
        Uses '0x8F92A1' specifically for '/docs/file.txt' to match Lecture 12 Slide 39 trace.
        """
        if path == "/docs/file.txt":
            return "0x8F92A1"
        raw = f"{self.volume_id}:{inode}:{generation}:{path}".encode("utf-8")
        digest = hashlib.sha256(raw).hexdigest()[:6].upper()
        handle = f"0x{digest}"
        # Guard against rare 24-bit hash collision
        suffix = 0
        while handle in self.metadata_table:
            suffix += 1
            digest = hashlib.sha256(raw + str(suffix).encode("utf-8")).hexdigest()[:6].upper()
            handle = f"0x{digest}"
        return handle

    def init_default_filesystem(self):
        """Initialize the default filesystem state with /docs/file.txt (Chunk 104, 2x replicas)."""
        with self.lock:
            self.datanode_mgr.reset_storage()
            self.vfs_table.clear()
            self.metadata_table.clear()
            self.hdfs_master.chunk_locations.clear()
            self.hdfs_master.next_chunk_id = 104
            self.next_inode = 1001

            sample_path = "/docs/file.txt"
            inode = self.next_inode
            self.next_inode += 1
            generation = 1
            file_handle = self.generate_file_handle(sample_path, inode, generation)
            sample_data = "Distributed File System Simulator: NFS and HDFS in Python."

            chunk_ids = self.hdfs_master.allocate_and_store_chunks(
                sample_data, forced_chunk_ids=[104]
            )
            self.vfs_table[sample_path] = file_handle
            self.metadata_table[file_handle] = {
                "path": sample_path,
                "volume_id": self.volume_id,
                "inode": inode,
                "generation": generation,
                "mtime": 17000000,  # Matches Slide 39 sample trace
                "size": len(sample_data.encode("utf-8")),
                "chunks": chunk_ids,
            }

    def lookup(self, path: str) -> str:
        """Feature 1: VFS path lookup table returning an opaque File Handle."""
        if not path or not path.startswith("/"):
            raise ValueError(f"Invalid absolute path: {path!r}")
        with self.lock:
            if path in self.vfs_table:
                return self.vfs_table[path]
            inode = self.next_inode
            self.next_inode += 1
            generation = 1
            handle = self.generate_file_handle(path, inode, generation)
            self.vfs_table[path] = handle
            self.metadata_table[handle] = {
                "path": path,
                "volume_id": self.volume_id,
                "inode": inode,
                "generation": generation,
                "mtime": 17000000,
                "size": 0,
                "chunks": [],
            }
            return handle

    def getattr(self, file_handle: str) -> Optional[dict]:
        """Feature 2: Fetch file attributes (including mtime) for TTL validation."""
        with self.lock:
            meta = self.metadata_table.get(file_handle)
            if not meta:
                return None
            return {
                "file_handle": file_handle,
                "path": meta["path"],
                "volume_id": meta["volume_id"],
                "inode": meta["inode"],
                "generation": meta["generation"],
                "mtime": meta["mtime"],
                "size": meta["size"],
                "chunks": list(meta["chunks"]),
            }

    def read(self, file_handle: str) -> Optional[dict]:
        """Read file data by assembling its HDFS chunks from surviving DataNodes."""
        with self.lock:
            meta = self.metadata_table.get(file_handle)
            if not meta:
                return None
            data = self.hdfs_master.read_file_chunks(meta["chunks"])
            return {
                "file_handle": file_handle,
                "data": data,
                "mtime": meta["mtime"],
                "size": meta["size"],
            }

    def write(self, file_handle: str, data: str) -> Optional[dict]:
        """Feature 2 & 3: Write new data, slice into 2x-replicated chunks, and bump mtime."""
        with self.lock:
            meta = self.metadata_table.get(file_handle)
            if not meta:
                return None

            old_chunks = list(meta["chunks"])
            # Preserve Chunk 104 as first chunk for /docs/file.txt demo trace consistency
            forced_ids = [104] if old_chunks and old_chunks[0] == 104 else None
            new_chunk_ids = self.hdfs_master.allocate_and_store_chunks(
                data, forced_chunk_ids=forced_ids
            )

            # Advance mtime by 50 to match Slide 39 trace (17000000 -> 17000050)
            new_mtime = meta["mtime"] + 50
            meta["mtime"] = new_mtime
            meta["size"] = len(data.encode("utf-8"))
            meta["chunks"] = new_chunk_ids

            referenced = {
                cid for entry in self.metadata_table.values() for cid in entry["chunks"]
            }
            self.hdfs_master.remove_unused_chunks(old_chunks, referenced)

            return {
                "file_handle": file_handle,
                "mtime": new_mtime,
                "size": meta["size"],
                "chunks": list(new_chunk_ids),
            }

    def fail_datanode(self, node_name: str) -> List[dict]:
        """Trigger DataNode failure and automatic 2x replication recovery."""
        return self.hdfs_master.handle_datanode_failure(node_name)

    def get_status(self) -> dict:
        """Return server metadata, active DataNodes, and chunk replica map."""
        with self.lock:
            return {
                "active_nodes": dict(self.datanode_mgr.active_nodes),
                "chunk_locations": {
                    str(k): list(v) for k, v in self.hdfs_master.chunk_locations.items()
                },
                "vfs_table": dict(self.vfs_table),
                "metadata_table": dict(self.metadata_table),
            }


class DistributedFSServer:
    """Multi-threaded TCP Socket Server exposing newline-delimited JSON RPC."""

    def __init__(self, host: str = config.SERVER_HOST, port: int = config.SERVER_PORT):
        self.host = host
        self.port = port
        self.vfs_server = VFSServer()
        self.sock: Optional[socket.socket] = None
        self.is_running = False
        self.server_thread: Optional[threading.Thread] = None

    def start(self, blocking: bool = True):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind((self.host, self.port))
        self.sock.listen(16)
        self.sock.settimeout(0.5)
        self.is_running = True
        print(
            f"[SERVER] Distributed File System Server listening on {self.host}:{self.port}",
            flush=True,
        )

        if blocking:
            self._serve()
        else:
            self.server_thread = threading.Thread(target=self._serve, daemon=True)
            self.server_thread.start()

    def _serve(self):
        while self.is_running:
            try:
                conn, addr = self.sock.accept()
                client_thread = threading.Thread(
                    target=self._handle_client, args=(conn, addr), daemon=True
                )
                client_thread.start()
            except socket.timeout:
                continue
            except OSError:
                break

    def _handle_client(self, conn: socket.socket, addr):
        with conn:
            buffer = ""
            while self.is_running:
                try:
                    raw = conn.recv(4096)
                    if not raw:
                        break
                    buffer += raw.decode("utf-8")
                    while "\n" in buffer:
                        line, buffer = buffer.split("\n", 1)
                        if not line.strip():
                            continue
                        request = json.loads(line.strip())
                        response = self._process_request(request)
                        conn.sendall((json.dumps(response) + "\n").encode("utf-8"))
                except (ConnectionResetError, BrokenPipeError):
                    break
                except Exception as exc:
                    err_resp = {"status": "ERROR", "error": str(exc)}
                    try:
                        conn.sendall((json.dumps(err_resp) + "\n").encode("utf-8"))
                    except OSError:
                        pass
                    break

    def _process_request(self, req: dict) -> dict:
        action = req.get("action")
        params = req.get("params", {})

        try:
            if action == "LOOKUP":
                handle = self.vfs_server.lookup(params.get("path", ""))
                return {"status": "OK", "file_handle": handle}

            if action == "GETATTR":
                meta = self.vfs_server.getattr(params.get("file_handle", ""))
                if meta:
                    return {"status": "OK", "attributes": meta}
                return {"status": "ERROR", "error": "FileHandle not found"}

            if action == "READ":
                res = self.vfs_server.read(params.get("file_handle", ""))
                if res:
                    return {
                        "status": "OK",
                        "data": res["data"],
                        "mtime": res["mtime"],
                        "size": res["size"],
                    }
                return {"status": "ERROR", "error": "FileHandle not found"}

            if action == "WRITE":
                res = self.vfs_server.write(params.get("file_handle", ""), params.get("data", ""))
                if res:
                    return {
                        "status": "OK",
                        "mtime": res["mtime"],
                        "size": res["size"],
                        "chunks": res["chunks"],
                    }
                return {"status": "ERROR", "error": "FileHandle not found"}

            if action == "FAIL_DATANODE":
                logs = self.vfs_server.fail_datanode(params.get("node_name", ""))
                return {"status": "OK", "recovery_logs": logs}

            if action == "STATUS":
                return {"status": "OK", **self.vfs_server.get_status()}

            if action == "RESET":
                self.vfs_server.init_default_filesystem()
                return {"status": "OK", "message": "System reset to default state"}

            if action == "PING":
                return {"status": "OK", "message": "PONG"}

            return {"status": "ERROR", "error": f"Unknown action: {action}"}
        except Exception as exc:
            return {"status": "ERROR", "error": str(exc)}

    def stop(self):
        self.is_running = False
        if self.sock:
            try:
                self.sock.close()
            except OSError:
                pass


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Distributed File System (NFS / HDFS) Server")
    parser.add_argument("--host", default=config.SERVER_HOST, help="Server host IP")
    parser.add_argument("--port", type=int, default=config.SERVER_PORT, help="Server port")
    args = parser.parse_args()

    server = DistributedFSServer(host=args.host, port=args.port)
    try:
        server.start(blocking=True)
    except KeyboardInterrupt:
        print("\n[SERVER] Shutting down server...", flush=True)
        server.stop()
