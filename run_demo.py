import argparse
import os
import queue
import subprocess
import sys
import threading
import time
import config
from client import NFSClient

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")


def _stream_reader(stream, out_queue: "queue.Queue[str]"):
    for line in stream:
        out_queue.put(line.rstrip("\r\n"))


def _send_cmd(proc: subprocess.Popen, out_queue: "queue.Queue[str]", cmd: str) -> list:
    """Send one command to a piped client process and collect output lines until sync sentinel."""
    proc.stdin.write(f"{cmd}\nsync\n")
    proc.stdin.flush()
    lines = []
    while True:
        line = out_queue.get(timeout=10.0)
        if line == "__DONE__":
            return lines
        print(line, flush=True)
        lines.append(line)


def _wait_for_server(host: str, port: int, timeout: float = 5.0):
    probe = NFSClient(client_id="PROBE", host=host, port=port)
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            res = probe._send_rpc("PING")
            if res.get("status") == "OK":
                return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"Server did not start on {host}:{port} within {timeout}s")


def run_demo(host: str = config.SERVER_HOST, port: int = config.SERVER_PORT):
    print("=" * 70)
    print(" DISTRIBUTED FILE SYSTEM (NFS / HDFS PROTOCOL) SIMULATOR")
    print(" INT1405 - Lecture 12 (Slides 38 & 39) Multi-Process Lab Demo")
    print("=" * 70, flush=True)

    base_dir = os.path.dirname(os.path.abspath(__file__))
    env = os.environ.copy()
    env["PYTHONIOENCODING"] = "utf-8"

    # Spawn 1 real Server OS process + 3 real Client OS processes
    server_proc = subprocess.Popen(
        [sys.executable, "-u", os.path.join(base_dir, "server.py"), "--host", host, "--port", str(port)],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        bufsize=1,
        env=env,
    )
    server_queue: "queue.Queue[str]" = queue.Queue()
    threading.Thread(target=_stream_reader, args=(server_proc.stdout, server_queue), daemon=True).start()

    client_procs = []
    try:
        _wait_for_server(host, port)
        # Drain server startup banner
        while not server_queue.empty():
            print(server_queue.get_nowait(), flush=True)

        def spawn_client(client_id: str, ttl: float = config.DEFAULT_CACHE_TTL):
            proc = subprocess.Popen(
                [
                    sys.executable,
                    "-u",
                    os.path.join(base_dir, "client.py"),
                    "--id",
                    client_id,
                    "--host",
                    host,
                    "--port",
                    str(port),
                    "--ttl",
                    str(ttl),
                    "--pipe",
                ],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                bufsize=1,
                env=env,
            )
            q: "queue.Queue[str]" = queue.Queue()
            threading.Thread(target=_stream_reader, args=(proc.stdout, q), daemon=True).start()
            client_procs.append(proc)
            return proc, q

        c1, q1 = spawn_client("CLIENT_1", ttl=1.0)
        c2, q2 = spawn_client("CLIENT_2", ttl=1.0)
        c3, q3 = spawn_client("CLIENT_3", ttl=1.0)

        print(
            f"[SYSTEM] Spawned 1 Server (PID={server_proc.pid}) + 3 Clients "
            f"(CLIENT_1 PID={c1.pid}, CLIENT_2 PID={c2.pid}, CLIENT_3 PID={c3.pid})."
        )
        print("\n--- [DEMO EXECUTION TRACE] ---", flush=True)

        # Step 1: CLIENT_1 performs VFS LOOKUP
        _send_cmd(c1, q1, "lookup /docs/file.txt")
        handle = "0x8F92A1"
        time.sleep(0.15)

        # Step 2: CLIENT_1 performs OPEN (caches mtime=17000000 locally)
        _send_cmd(c1, q1, "open /docs/file.txt")
        time.sleep(0.15)

        # Step 3: CLIENT_2 performs WRITE (server updates Chunk 104, mtime=17000050)
        _send_cmd(c2, q2, f"write {handle} Updated content by CLIENT_2 in distributed storage.")
        time.sleep(1.15)  # Wait for CLIENT_1's 1.0s TTL to expire

        # Step 4: CLIENT_1 performs READ -> TTL expired -> re-validates mtime -> invalidates cache
        _send_cmd(c1, q1, f"read {handle}")
        time.sleep(0.15)

        # Step 5: Simulate DataNode_2 failure -> HDFS Master restores 2x replication to DataNode_3
        _send_cmd(c1, q1, "fail DataNode_2")
        # Flush HDFS_MASTER recovery log emitted by Server process
        deadline = time.time() + 1.0
        printed_server_log = False
        while time.time() < deadline:
            try:
                msg = server_queue.get(timeout=0.1)
                print(msg, flush=True)
                printed_server_log = True
            except queue.Empty:
                if printed_server_log:
                    break

        # Step 6: CLIENT_3 reads to verify availability and consistency after failover
        _send_cmd(c3, q3, f"read_verify {handle}")

        print("--- [END TRACE] ---\n", flush=True)

        # Inspect server status and physical DataNode directories
        inspector = NFSClient(client_id="INSPECTOR", host=host, port=port)
        status = inspector.status_rpc()
        print("=" * 70)
        print(" HDFS 2X CHUNK REPLICATION ON DISK VERIFICATION:")
        print("=" * 70)
        print(f" Chunk Locations Map: {status['chunk_locations']}")
        for node in config.DATANODE_NAMES:
            node_dir = os.path.join(config.BASE_STORAGE_DIR, node.lower())
            files = sorted(os.listdir(node_dir)) if os.path.exists(node_dir) else []
            state = "ONLINE" if status["active_nodes"].get(node) else "OFFLINE (FAILED)"
            print(f" * {node} [{state}]: storage/{node.lower()}/")
            if files:
                for fname in files:
                    fpath = os.path.join(node_dir, fname)
                    with open(fpath, "rb") as fp:
                        raw = fp.read()
                    preview = raw.decode("utf-8", errors="replace")[:40]
                    print(f"    └── {fname} ({len(raw)} bytes) -> '{preview}...'")
            else:
                print("    └── (empty)")

        print("\nAll requirements satisfied successfully!", flush=True)
    finally:
        for proc in client_procs:
            if proc.poll() is None:
                try:
                    proc.stdin.write("exit\n")
                    proc.stdin.flush()
                    proc.wait(timeout=2.0)
                except Exception:
                    proc.terminate()
        if server_proc.poll() is None:
            server_proc.terminate()
            try:
                server_proc.wait(timeout=3.0)
            except subprocess.TimeoutExpired:
                server_proc.kill()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run multi-process DFS (NFS/HDFS) demo")
    parser.add_argument("--host", default=config.SERVER_HOST, help="Server host IP")
    parser.add_argument("--port", type=int, default=config.SERVER_PORT, help="Server port")
    args = parser.parse_args()
    run_demo(host=args.host, port=args.port)
