import os
import subprocess
import sys
import time
import unittest
import config
from client import NFSClient
from server import DistributedFSServer

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")


class TestDistributedFileSystem(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.test_port = 8889
        cls.server = DistributedFSServer(host=config.SERVER_HOST, port=cls.test_port)
        cls.server.start(blocking=False)
        time.sleep(0.3)

    @classmethod
    def tearDownClass(cls):
        cls.server.stop()

    def setUp(self):
        self.server.vfs_server.init_default_filesystem()

    def test_feature1_file_handle_and_vfs_lookup(self):
        """Feature 1 (30%): Opaque file handle generation, inode metadata, and VFS lookup."""
        client = NFSClient(client_id="TEST_CLIENT", port=self.test_port)

        handle = client.lookup("/docs/file.txt")
        self.assertEqual(handle, "0x8F92A1")
        # Idempotent lookup
        self.assertEqual(client.lookup("/docs/file.txt"), "0x8F92A1")

        meta = self.server.vfs_server.getattr(handle)
        self.assertEqual(meta["volume_id"], 1)
        self.assertEqual(meta["inode"], 1001)
        self.assertEqual(meta["generation"], 1)

        new_handle = client.lookup("/data/report.pdf")
        self.assertTrue(new_handle.startswith("0x"))
        self.assertEqual(len(new_handle), 8)
        self.assertNotEqual(new_handle, handle)

        # Invalid handle & path errors
        res_bad = client._send_rpc("GETATTR", {"file_handle": "0xDEAD00"})
        self.assertEqual(res_bad["status"], "ERROR")
        res_bad_path = client._send_rpc("LOOKUP", {"path": "relative/path.txt"})
        self.assertEqual(res_bad_path["status"], "ERROR")

    def test_feature2_close_to_open_cache_hit_and_invalidation(self):
        """Feature 2 (30%): Client cache hit within TTL and mtime invalidation on expiry."""
        c1 = NFSClient(client_id="CLIENT_1", port=self.test_port, ttl=0.5)
        c2 = NFSClient(client_id="CLIENT_2", port=self.test_port)

        handle = c1.open("/docs/file.txt")
        self.assertIn(handle, c1.cache)
        self.assertEqual(c1.cache[handle]["mtime"], 17000000)

        c2.write(handle, "Content updated by Client 2")

        # Before TTL expires -> serves stale cached copy (no server round-trip)
        cached_read = c1.read(handle)
        self.assertIn("Distributed File System Simulator", cached_read)

        # After TTL expires -> GETATTR detects mtime 17000050 != 17000000 -> invalidates cache
        time.sleep(0.6)
        fresh_read = c1.read(handle)
        self.assertEqual(fresh_read, "Content updated by Client 2")
        self.assertEqual(c1.cache[handle]["mtime"], 17000050)

    def test_feature2_ttl_refresh_when_unchanged(self):
        """Feature 2 (30%): TTL expiration with unchanged server mtime refreshes TTL without re-read."""
        c1 = NFSClient(client_id="CLIENT_1", port=self.test_port, ttl=0.3)
        handle = c1.open("/docs/file.txt")
        old_cached_at = c1.cache[handle]["cached_at"]

        time.sleep(0.4)
        content = c1.read(handle)
        self.assertIn("Distributed File System Simulator", content)
        self.assertGreater(c1.cache[handle]["cached_at"], old_cached_at)

    def test_feature3_multi_chunk_utf8_and_no_id_collision(self):
        """Feature 3 (25%): Multi-chunk byte slicing (>64B UTF-8) avoids chunk ID collisions."""
        c2 = NFSClient(client_id="CLIENT_2", port=self.test_port)
        handle = c2.lookup("/docs/file.txt")

        # Vietnamese UTF-8 payload (> 150 bytes -> 3 chunks: 104, 105, 106)
        payload = (
            "Hệ thống phân tán PTITHCM - Kiểm thử cắt khối UTF-8 nhiều chunk "
            "với kích thước 64 bytes mỗi chunk để đảm bảo không trùng chunk_id."
        )
        byte_len = len(payload.encode("utf-8"))
        self.assertGreater(byte_len, 128)

        write_res = c2.write(handle, payload)
        chunk_ids = write_res["chunks"]
        self.assertEqual(chunk_ids, [104, 105, 106])
        self.assertEqual(len(set(chunk_ids)), len(chunk_ids))

        # Every chunk on disk must be <= 64 bytes and replicated 2x
        for cid in chunk_ids:
            locs = self.server.vfs_server.hdfs_master.chunk_locations[cid]
            self.assertEqual(len(locs), 2)
            for node in locs:
                fpath = os.path.join(config.BASE_STORAGE_DIR, node.lower(), f"chunk_{cid}.dat")
                self.assertTrue(os.path.exists(fpath))
                self.assertLessEqual(os.path.getsize(fpath), config.CHUNK_SIZE)

        # Round-trip read reconstructs exact UTF-8 string
        c3 = NFSClient(client_id="CLIENT_3", port=self.test_port)
        self.assertEqual(c3.read(handle), payload)

        # Shrinking back to 1 chunk cleans up orphaned chunks 105 and 106
        small_res = c2.write(handle, "Small content")
        self.assertEqual(small_res["chunks"], [104])
        self.assertNotIn(105, self.server.vfs_server.hdfs_master.chunk_locations)
        self.assertNotIn(106, self.server.vfs_server.hdfs_master.chunk_locations)

    def test_feature3_hdfs_failure_recovery_and_idempotency(self):
        """Feature 3 (25%): 2x chunk replication and automatic recovery after DataNode_2 fails."""
        c1 = NFSClient(client_id="CLIENT_1", port=self.test_port)
        handle = c1.lookup("/docs/file.txt")

        locs = self.server.vfs_server.hdfs_master.chunk_locations[104]
        self.assertEqual(locs, ["DataNode_1", "DataNode_2"])

        dn3_path = os.path.join(config.BASE_STORAGE_DIR, "datanode_3", "chunk_104.dat")
        self.assertFalse(os.path.exists(dn3_path))

        res = c1.fail_datanode_rpc("DataNode_2")
        logs = res["recovery_logs"]
        self.assertEqual(len(logs), 1)
        self.assertEqual(logs[0]["chunk_id"], 104)
        self.assertEqual(logs[0]["target_node"], "DataNode_3")

        new_locs = self.server.vfs_server.hdfs_master.chunk_locations[104]
        self.assertEqual(new_locs, ["DataNode_1", "DataNode_3"])
        self.assertTrue(os.path.exists(dn3_path))

        # Re-failing DataNode_2 is idempotent
        self.assertEqual(c1.fail_datanode_rpc("DataNode_2")["recovery_logs"], [])

        # Unknown DataNode returns RPC error
        bad = c1._send_rpc("FAIL_DATANODE", {"node_name": "DataNode_99"})
        self.assertEqual(bad["status"], "ERROR")

        # Client 3 reads intact content seamlessly after failover
        c3 = NFSClient(client_id="CLIENT_3", port=self.test_port)
        self.assertIn("Distributed File System Simulator", c3.read(handle))

    def test_feature3_all_replicas_lost_no_crash(self):
        """Feature 3 (25%): Losing every surviving replica returns clean IOError, not IndexError."""
        c1 = NFSClient(client_id="CLIENT_1", port=self.test_port)
        handle = c1.lookup("/docs/file.txt")
        c1.fail_datanode_rpc("DataNode_2")
        c1.fail_datanode_rpc("DataNode_1")
        c1.fail_datanode_rpc("DataNode_3")

        res = c1._send_rpc("READ", {"file_handle": handle})
        self.assertEqual(res["status"], "ERROR")
        self.assertIn("unavailable", res["error"])

    def test_feature4_multiprocess_demo_trace(self):
        """Feature 4 (15%): End-to-end multi-process demo reproduces Slide 39 trace lines."""
        base_dir = os.path.dirname(os.path.abspath(__file__))
        env = os.environ.copy()
        env["PYTHONIOENCODING"] = "utf-8"
        proc = subprocess.run(
            [sys.executable, os.path.join(base_dir, "run_demo.py"), "--port", "8890"],
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=20,
            env=env,
        )
        self.assertEqual(proc.returncode, 0, msg=proc.stderr + proc.stdout)
        expected_lines = [
            "[CLIENT_1] LOOKUP path='/docs/file.txt' -> Obtained FileHandle 0x8F92A1.",
            "[CLIENT_1] OPEN -> Fetched Attributes (mtime=17000000). Cached locally.",
            "[CLIENT_2] WRITE FileHandle 0x8F92A1 -> Modified server file (mtime=17000050).",
            "[CLIENT_1] READ -> TTL expired. Re-validated mtime (17000050 != 17000000). Local cache invalidated!",
            "[HDFS_MASTER] DataNode_2 failed! Re-replicating Chunk 104 to DataNode_3 (2x restored).",
        ]
        for line in expected_lines:
            self.assertIn(line, proc.stdout)


if __name__ == "__main__":
    unittest.main(verbosity=2)
