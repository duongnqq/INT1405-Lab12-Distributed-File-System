# BÁO CÁO THIẾT KẾ (DESIGN REPORT)
## Lecture 12: Distributed File System (NFS / HDFS Protocol) Simulator

| Mục | Thông tin |
| :--- | :--- |
| **Trường / Khoa** | Khoa Công nghệ Thông tin 2, Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh (PTITHCM) |
| **Học phần** | INT1405 — Hệ thống Phân tán |
| **Chương** | Lecture 12: Distributed File Systems (Slides 03, 05, 07, 08, 17, 18, 20, 38–39) |
| **Sinh viên** | Nguyễn Quốc Dương |
| **Mã sinh viên** | `N23DCCN150` |
| **Email trường** | `n23dccn150@student.ptithcm.edu.vn` |
| **Mã nguồn** | [`config.py`](config.py), [`server.py`](server.py), [`client.py`](client.py), [`run_demo.py`](run_demo.py), [`test_system.py`](test_system.py) (100% Python Standard Library) |

---

## 1. Tổng quan & Kiến trúc hệ thống

Chương trình mô phỏng một **Hệ thống tệp phân tán (Distributed File System)** kết hợp hai mô hình cốt lõi đã học trong Lecture 12: **NFS (Network File System)** ở tầng giao tiếp Client–Server/metadata và **HDFS (Hadoop Distributed File System)** ở tầng chia khối (chunk slicing), nhân bản (`2x replication`) và tự phục hồi khi lỗi DataNode.

```text
   +------------+        +------------+        +------------+
   |  CLIENT_1  |        |  CLIENT_2  |        |  CLIENT_3  |
   | LocalCache |        | LocalCache |        | LocalCache |
   |  & TTL     |        |  & TTL     |        |  & TTL     |
   +-----+------+        +-----+------+        +-----+------+
         |                     |                     |
         +----------+----------+----------+----------+
                    |  Newline-delimited JSON RPC over TCP (127.0.0.1:8888)
                    v
         +-------------------------------------------+
         |          DistributedFSServer              |
         |  - Multi-threaded TCP socket listener     |
         |  - VFSServer (Path -> FileHandle, Inode,  |
         |    volume_id, generation, mtime, size)    |
         |  - HDFSMaster (UTF-8 64B chunk slicing,   |
         |    2x replication, failover re-replicate) |
         +---------------------+---------------------+
                               |
          +--------------------+--------------------+
          v                    v                    v
+-------------------+ +-------------------+ +-------------------+
| storage/datanode_1| | storage/datanode_2| | storage/datanode_3|
|   chunk_104.dat   | |   chunk_104.dat   | |   chunk_104.dat   |
|     [ONLINE]      | | [OFFLINE/FAILED]  | | [ONLINE/RESTORED] |
+-------------------+ +-------------------+ +-------------------+
```

### Giao thức RPC qua TCP Socket
Mỗi yêu cầu/phản hồi là một dòng JSON kết thúc bằng `\n` (newline-delimited JSON over TCP):
* `LOOKUP {path}` → trả về `{file_handle}`
* `GETATTR {file_handle}` → trả về `{path, volume_id, inode, generation, mtime, size, chunks}`
* `READ {file_handle}` → trả về `{data, mtime, size}`
* `WRITE {file_handle, data}` → trả về `{mtime, size, chunks}`
* `FAIL_DATANODE {node_name}` → đánh dấu DataNode lỗi và trả về `{recovery_logs}`
* `STATUS` / `RESET` / `PING` → hỗ trợ kiểm tra trạng thái đa tiến trình, reset dữ liệu và health-check.

---

## 2. Thiết kế 4 tính năng trọng tâm

### 2.1. Opaque File Handle & VFS Lookup Table (30% — Slides 03, 05)
* **Nguyên lý:** Trong NFS, client chỉ dùng đường dẫn chuỗi ở lần `LOOKUP` đầu tiên; sau đó server trả về **File Handle đục (opaque handle)** để mọi RPC tiếp theo (`GETATTR`, `READ`, `WRITE`) độc lập với cấu trúc cây thư mục (stateless design).
* **Triển khai trong `VFSServer` ([`server.py`](server.py)):**
  * `vfs_table`: ánh xạ `absolute_path -> file_handle`.
  * `metadata_table`: lưu đầy đủ `{path, volume_id, inode, generation, mtime, size, chunks}` (mô phỏng cấu trúc `(Volume ID, Inode Number, Generation Count)` theo Slide 05).
  * Đường dẫn mẫu `/docs/file.txt` được ánh xạ cố định sang `0x8F92A1` (inode `1001`, volume `1`, generation `1`) để khớp vết log mẫu Slide 39.
  * Các đường dẫn khác sinh handle bằng `SHA-256(f"{volume_id}:{inode}:{generation}:{path}")[:6]` (có kiểm tra chống đụng độ).
  * Từ chối đường dẫn không tuyệt đối và handle không tồn tại bằng phản hồi `status: "ERROR"`.

### 2.2. Close-to-Open Caching & TTL Attribute Validation (30% — Slides 07, 08)
* **Nguyên lý:** NFS đánh đổi tính nhất quán POSIX nghiêm ngặt lấy hiệu năng thông qua **Close-to-Open** và **attribute cache TTL** (thường 3–60s ngoài thực tế; lab rút xuống `1.0s–2.0s` để minh chứng nhanh).
* **Triển khai trong `NFSClient` ([`client.py`](client.py)):**
  * **`OPEN`**: Gọi `GETATTR` lấy `mtime` hiện tại và `READ` lấy dữ liệu, lưu vào `self.cache[handle] = {data, mtime, cached_at, ttl}`.
  * **`WRITE`**: Gửi dữ liệu mới lên server; server nhân bản chunk và tăng `mtime` (`17000000 → 17000050`).
  * **`READ`**:
    * Nếu `elapsed < ttl`: **Cache HIT**, trả trực tiếp dữ liệu trong bộ nhớ cục bộ.
    * Nếu `elapsed >= ttl`: **TTL Expired**, client gửi `GETATTR` để đối chiếu `server_mtime` với `cached_mtime`:
      * Nếu `server_mtime != cached_mtime`: vô hiệu hóa cache, ghi log `[CLIENT_1] READ -> TTL expired. Re-validated mtime (17000050 != 17000000). Local cache invalidated!`, sau đó gọi `READ` lấy dữ liệu mới và cập nhật cache.
      * Nếu `server_mtime == cached_mtime`: dữ liệu chưa đổi, chỉ gia hạn `cached_at` mà không tải lại nội dung file.
    * Nếu cache miss (ví dụ `CLIENT_3` đọc lần đầu): gọi `READ` và lưu vào cache cục bộ.

### 2.3. HDFS Byte-Level Chunk Slicing, 2x Replication & Recovery (25% — Slides 17, 18, 20)
* **Nguyên lý:** Tệp được cắt thành nhiều khối (block/chunk) nhỏ, lưu dưới dạng các tệp vật lý trên các DataNode độc lập với hệ số nhân bản `REPLICATION_FACTOR = 2` (bản gốc thực tế GFS/HDFS thường dùng `64MB/128MB` và `3x`).
* **Triển khai trong `DataNodeManager` & `HDFSMaster` ([`server.py`](server.py)):**
  * **Cắt lát theo byte UTF-8 (`CHUNK_SIZE = 64 bytes`):** Dữ liệu được mã hóa UTF-8 trước khi cắt bằng chế độ nhị phân `"wb"`/`"rb"` và ghép lại bằng `b"".join(...).decode("utf-8")`, đảm bảo an toàn với văn bản tiếng Việt nhiều byte trên ranh giới chunk.
  * **Quản lý `next_chunk_id` không đụng độ:** Bắt đầu từ `104` (khớp Slide 39). Sau khi cấp phát chunk `cid`, bộ đếm luôn cập nhật `next_chunk_id = max(next_chunk_id, cid + 1)` để ghi nhiều chunk (`[104, 105, 106]`) không bao giờ ghi đè lẫn nhau. Khi file thu nhỏ sau ghi đè, các chunk mồ côi được dọn sạch khỏi metadata và ổ đĩa.
  * **Tự động tái nhân bản khi node lỗi:** Khi `DataNode_2` chuyển trạng thái offline, `HDFSMaster` quét `chunk_locations`, giữ lại replica còn sống (`DataNode_1`), chọn node khỏe chưa giữ chunk (`DataNode_3`), sao chép dữ liệu sang node đích và ghi log `[HDFS_MASTER] DataNode_2 failed! Re-replicating Chunk 104 to DataNode_3 (2x restored).`.
  * **Xử lý lỗi biên:** Bắt lỗi `DataNode` không tồn tại, xử lý idempotent khi gọi fail lặp lại cùng một node, và xử lý an toàn khi mất hết toàn bộ bản sao (báo `CRITICAL` + trả `IOError` qua RPC thay vì crash `IndexError`).

### 2.4. Kiến trúc đa tiến trình & Trace Log (15% — Slides 38, 39)
* [`run_demo.py`](run_demo.py) khởi chạy thực sự **1 tiến trình Server (`server.py`)** và **3 tiến trình Client độc lập (`client.py` cho `CLIENT_1`, `CLIENT_2`, `CLIENT_3`)** bằng `subprocess.Popen`, giao tiếp hoàn toàn qua TCP socket `127.0.0.1:8888`.
* Đảm bảo khóa đồng bộ (`threading.Lock`) trên `VFSServer` và `HDFSMaster` cho nhiều kết nối client đồng thời.
* Các dòng log trên console khớp chính xác 100% mẫu Slide 39 (xem [`logs/sample_trace.txt`](logs/sample_trace.txt)).

---

## 3. Kiểm thử & Đối chiếu tiêu chí chấm (Grading Rubric)

| Tiêu chí chấm | Trọng số | Cách đáp ứng | Kiểm chứng tự động (`test_system.py`) |
| :--- | :---: | :--- | :--- |
| NFS File Handle & RPC VFS Lookup | **30%** | `VFSServer.lookup()` + opaque handle `0x8F92A1` + `(volume_id, inode, generation)` | `test_feature1_file_handle_and_vfs_lookup` — PASS |
| Close-to-Open Caching & TTL Attribute Validation | **30%** | `NFSClient` cache cục bộ, `GETATTR` kiểm tra `mtime`, invalidation & TTL refresh | `test_feature2_close_to_open_cache_hit_and_invalidation`, `test_feature2_ttl_refresh_when_unchanged` — PASS |
| HDFS Chunk Slicing & Replication Recovery | **25%** | Cắt chunk 64 byte UTF-8, nhân bản 2x trên đĩa, tự khôi phục khi DataNode chết, dọn chunk mồ côi | `test_feature3_multi_chunk_utf8_and_no_id_collision`, `test_feature3_hdfs_failure_recovery_and_idempotency`, `test_feature3_all_replicas_lost_no_crash` — PASS |
| Code Quality, Documentation & Design Report | **15%** | Tách module rõ ràng, chỉ dùng stdlib, log đa tiến trình khớp Slide 39, `README.md` & `DESIGN_REPORT.md` | `test_feature4_multiprocess_demo_trace` — PASS |

---

## 4. Hạn chế & Hướng mở rộng (tham chiếu bài giảng)

* Mô phỏng hiện tại chạy trên `localhost` và lưu DataNode dưới dạng thư mục cục bộ; có thể tách mỗi DataNode thành một tiến trình socket riêng gửi Heartbeat mỗi 3s và Block Report định kỳ (Slide 20).
* Có thể bổ sung kiểm tra toàn vẹn khối bằng mã băm **CRC-32** cho từng chunk (Slide 20) và xác thực kênh RPC bằng Kerberos/RPCSEC_GSS (Slide 24).
* Với NFSv4 thực tế, có thể bổ sung cơ chế state/delegation và khóa file byte-range thay cho chỉ dựa vào `mtime` TTL.

---

## 5. Tài liệu tham khảo

1. Lê Hà Thanh. *INT1405 — Distributed Systems, Lecture 12: Distributed File Systems* (Slides 03, 05, 07, 08, 17, 18, 20, 38–39). Khoa CNTT 2, PTITHCM, HK1 2026–2027.
2. Tanenbaum, A. S., & van Steen, M. *Distributed Systems: Principles and Paradigms* (2nd Edition), Chapter 11 — Distributed File Systems.
