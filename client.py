import json
import socket
import sys
import time
from typing import Dict, Optional
import config

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")


class NFSClient:
    """
    NFS Client implementing Close-to-Open consistency caching,
    TTL-based mtime attribute validation, and TCP JSON-RPC communication.
    """

    def __init__(
        self,
        client_id: str = "CLIENT_1",
        host: str = config.SERVER_HOST,
        port: int = config.SERVER_PORT,
        ttl: float = config.DEFAULT_CACHE_TTL,
    ):
        self.client_id = client_id
        self.host = host
        self.port = port
        self.default_ttl = ttl
        # Local client-side cache: file_handle -> {data, mtime, cached_at, ttl}
        self.cache: Dict[str, dict] = {}
        self.path_to_handle: Dict[str, str] = {}

    def _send_rpc(self, action: str, params: Optional[dict] = None) -> dict:
        """Send one newline-delimited JSON RPC request over TCP and return the JSON response."""
        req = {
            "client_id": self.client_id,
            "action": action,
            "params": params or {},
        }
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(5.0)
            sock.connect((self.host, self.port))
            sock.sendall((json.dumps(req) + "\n").encode("utf-8"))

            buffer = ""
            while True:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                buffer += chunk.decode("utf-8")
                if "\n" in buffer:
                    line = buffer.split("\n", 1)[0]
                    return json.loads(line)
        raise ConnectionError(f"No response received from server for action: {action}")

    def lookup(self, path: str) -> str:
        """
        NFS LOOKUP RPC: Resolve file path to opaque File Handle.
        Trace: [CLIENT_1] LOOKUP path='/docs/file.txt' -> Obtained FileHandle 0x8F92A1.
        """
        res = self._send_rpc("LOOKUP", {"path": path})
        if res.get("status") != "OK":
            raise RuntimeError(f"LOOKUP failed: {res.get('error')}")
        handle = res["file_handle"]
        self.path_to_handle[path] = handle
        print(f"[{self.client_id}] LOOKUP path='{path}' -> Obtained FileHandle {handle}.", flush=True)
        return handle

    def open(self, path: str, ttl: Optional[float] = None) -> str:
        """
        NFS OPEN: Fetch attributes (mtime) and file data from server, then cache locally.
        Trace: [CLIENT_1] OPEN -> Fetched Attributes (mtime=17000000). Cached locally.
        """
        if ttl is None:
            ttl = self.default_ttl

        handle = self.path_to_handle.get(path)
        if not handle:
            handle = self.lookup(path)

        attr_res = self._send_rpc("GETATTR", {"file_handle": handle})
        if attr_res.get("status") != "OK":
            raise RuntimeError(f"GETATTR failed: {attr_res.get('error')}")
        mtime = attr_res["attributes"]["mtime"]

        read_res = self._send_rpc("READ", {"file_handle": handle})
        if read_res.get("status") != "OK":
            raise RuntimeError(f"READ failed: {read_res.get('error')}")

        self.cache[handle] = {
            "data": read_res["data"],
            "mtime": mtime,
            "cached_at": time.time(),
            "ttl": ttl,
        }
        print(
            f"[{self.client_id}] OPEN -> Fetched Attributes (mtime={mtime}). Cached locally.",
            flush=True,
        )
        return handle

    def write(self, file_handle: str, data: str) -> dict:
        """
        NFS WRITE: Flush modified data to server (HDFS 2x chunk replication + mtime bump).
        Trace: [CLIENT_2] WRITE FileHandle 0x8F92A1 -> Modified server file (mtime=17000050).
        """
        res = self._send_rpc("WRITE", {"file_handle": file_handle, "data": data})
        if res.get("status") != "OK":
            raise RuntimeError(f"WRITE failed: {res.get('error')}")
        mtime = res["mtime"]
        if file_handle in self.cache:
            self.cache[file_handle]["data"] = data
            self.cache[file_handle]["mtime"] = mtime
            self.cache[file_handle]["cached_at"] = time.time()
        print(
            f"[{self.client_id}] WRITE FileHandle {file_handle} -> Modified server file (mtime={mtime}).",
            flush=True,
        )
        return res

    def read(self, file_handle: str, force_expired: bool = False) -> str:
        """
        NFS READ: Serve from local cache while TTL is valid; on TTL expiry re-validate mtime
        via GETATTR, invalidating and re-fetching when the server copy has changed.
        """
        cached_entry = self.cache.get(file_handle)
        if cached_entry:
            elapsed = time.time() - cached_entry["cached_at"]
            is_expired = force_expired or (elapsed >= cached_entry["ttl"])

            if not is_expired:
                return cached_entry["data"]

            attr_res = self._send_rpc("GETATTR", {"file_handle": file_handle})
            if attr_res.get("status") != "OK":
                raise RuntimeError(f"GETATTR failed: {attr_res.get('error')}")

            server_mtime = attr_res["attributes"]["mtime"]
            cached_mtime = cached_entry["mtime"]

            if server_mtime != cached_mtime:
                print(
                    f"[{self.client_id}] READ -> TTL expired. Re-validated mtime "
                    f"({server_mtime} != {cached_mtime}). Local cache invalidated!",
                    flush=True,
                )
                read_res = self._send_rpc("READ", {"file_handle": file_handle})
                if read_res.get("status") != "OK":
                    raise RuntimeError(f"READ failed: {read_res.get('error')}")
                fresh_data = read_res["data"]
                self.cache[file_handle] = {
                    "data": fresh_data,
                    "mtime": server_mtime,
                    "cached_at": time.time(),
                    "ttl": cached_entry["ttl"],
                }
                return fresh_data

            # Unchanged on server: keep cached copy and reset TTL window
            cached_entry["cached_at"] = time.time()
            return cached_entry["data"]

        # Cache miss: fetch from server and cache locally
        read_res = self._send_rpc("READ", {"file_handle": file_handle})
        if read_res.get("status") != "OK":
            raise RuntimeError(f"READ failed: {read_res.get('error')}")
        self.cache[file_handle] = {
            "data": read_res["data"],
            "mtime": read_res["mtime"],
            "cached_at": time.time(),
            "ttl": self.default_ttl,
        }
        return read_res["data"]

    def fail_datanode_rpc(self, node_name: str) -> dict:
        """Send RPC to simulate DataNode failure and trigger HDFS 2x recovery."""
        res = self._send_rpc("FAIL_DATANODE", {"node_name": node_name})
        if res.get("status") != "OK":
            raise RuntimeError(f"FAIL_DATANODE failed: {res.get('error')}")
        return res

    def status_rpc(self) -> dict:
        """Query server metadata, active DataNodes, and chunk replica map."""
        res = self._send_rpc("STATUS")
        if res.get("status") != "OK":
            raise RuntimeError(f"STATUS failed: {res.get('error')}")
        return res


def run_interactive(client: NFSClient, pipe_mode: bool = False):
    """Run an interactive REPL (or quiet line-piped mode when orchestrated by run_demo.py)."""
    if not pipe_mode:
        print(f"=== Interactive NFS Client [{client.client_id}] ===")
        print("Commands:")
        print("  lookup <path>         - Resolve path to FileHandle")
        print("  open <path>           - Open file and cache locally")
        print("  read <handle>         - Read file (Close-to-Open cache + TTL check)")
        print("  write <handle> <text> - Write data to file")
        print("  fail <node_name>      - Simulate DataNode failure (e.g. DataNode_2)")
        print("  status                - Show server DataNode & chunk replica status")
        print("  exit                  - Quit interactive session\n")

    while True:
        try:
            if pipe_mode:
                line = sys.stdin.readline()
                if not line:
                    break
                cmd_line = line.strip()
            else:
                cmd_line = input(f"{client.client_id}> ").strip()

            if not cmd_line:
                continue

            parts = cmd_line.split(" ", 2)
            cmd = parts[0].lower()

            if cmd == "exit":
                break
            elif cmd == "sync":
                print("__DONE__", flush=True)
            elif cmd == "lookup":
                if len(parts) > 1:
                    client.lookup(parts[1])
                else:
                    print("Usage: lookup <path>", flush=True)
            elif cmd == "open":
                if len(parts) > 1:
                    client.open(parts[1])
                else:
                    print("Usage: open <path>", flush=True)
            elif cmd == "read":
                if len(parts) > 1:
                    content = client.read(parts[1])
                    if not pipe_mode:
                        print(f"[{client.client_id}] Content: {content}", flush=True)
                else:
                    print("Usage: read <handle>", flush=True)
            elif cmd == "read_verify":
                if len(parts) > 1:
                    content = client.read(parts[1])
                    print(
                        f"[{client.client_id}] READ FileHandle {parts[1]} -> "
                        f"Verified data ({len(content.encode('utf-8'))} bytes): '{content}'",
                        flush=True,
                    )
                else:
                    print("Usage: read_verify <handle>", flush=True)
            elif cmd == "write":
                if len(parts) > 2:
                    client.write(parts[1], parts[2])
                else:
                    print("Usage: write <handle> <content>", flush=True)
            elif cmd == "fail":
                if len(parts) > 1:
                    client.fail_datanode_rpc(parts[1])
                else:
                    print("Usage: fail <DataNode_Name>", flush=True)
            elif cmd == "status":
                print(json.dumps(client.status_rpc(), indent=2), flush=True)
            else:
                print(f"Unknown command: {cmd}", flush=True)
        except (KeyboardInterrupt, EOFError):
            break
        except Exception as exc:
            print(f"[{client.client_id}] Error: {exc}", flush=True)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Distributed File System Client (NFS Client)")
    parser.add_argument("--id", default="CLIENT_1", help="Client ID (e.g. CLIENT_1, CLIENT_2, CLIENT_3)")
    parser.add_argument("--host", default=config.SERVER_HOST, help="Server host IP")
    parser.add_argument("--port", type=int, default=config.SERVER_PORT, help="Server port")
    parser.add_argument("--ttl", type=float, default=config.DEFAULT_CACHE_TTL, help="Cache TTL in seconds")
    parser.add_argument(
        "--action",
        choices=["lookup", "open", "read", "write", "fail_node", "status"],
        help="Single RPC action to execute",
    )
    parser.add_argument("--path", default="/docs/file.txt", help="File path")
    parser.add_argument("--handle", default="0x8F92A1", help="File handle")
    parser.add_argument("--data", default="Updated content from client", help="Data to write")
    parser.add_argument("--node", default="DataNode_2", help="DataNode to fail")
    parser.add_argument("--interactive", action="store_true", help="Start interactive REPL mode")
    parser.add_argument("--pipe", action="store_true", help="Quiet line-piped mode for orchestrator")
    args = parser.parse_args()

    client = NFSClient(client_id=args.id, host=args.host, port=args.port, ttl=args.ttl)

    if args.interactive or args.pipe:
        run_interactive(client, pipe_mode=args.pipe)
    elif args.action == "lookup":
        client.lookup(args.path)
    elif args.action == "open":
        client.open(args.path)
    elif args.action == "read":
        content = client.read(args.handle)
        print(f"[{args.id}] File Content: {content}", flush=True)
    elif args.action == "write":
        client.write(args.handle, args.data)
    elif args.action == "fail_node":
        res = client.fail_datanode_rpc(args.node)
        for entry in res.get("recovery_logs", []):
            print(entry["log"], flush=True)
    elif args.action == "status":
        print(json.dumps(client.status_rpc(), indent=2), flush=True)
    else:
        print(f"Client {args.id} initialized. Use --help to view available commands.")
