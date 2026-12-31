# INT1405 — Hệ thống Phân tán | Lecture 12: Distributed File System (NFS/HDFS) Simulator

## (A) Thông tin chung

| Mục | Thông tin |
| :--- | :--- |
| **Trường / Khoa** | Khoa Công nghệ Thông tin 2, Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh |
| **Môn học phần** | INT1405 Hệ thống Phân tán |
| **Họ và tên sinh viên** | Nguyễn Quốc Dương |
| **Mã sinh viên** | `N23DCCN150` |
| **Email trường cung cấp** | `n23dccn150@student.ptithcm.edu.vn` |
| **Tài khoản GitHub** | `duongnqq` (repository ở chế độ **Public** để giảng viên `lehathanh@ptithcm.edu.vn` truy cập chấm bài) |

---

## (B) Thông tin mô tả bài tập

### 1. Chương và đề bài như đã giao

* **Chương:** Lecture 12 — *Distributed File Systems* (Slides 38–39)
* **Tên bài tập:** Distributed File System (NFS/HDFS) Simulator
* **Ngôn ngữ cho phép:** Python, Java, or Go (Sockets) — **chọn Python 3 (TCP Sockets)**, chỉ dùng thư viện chuẩn (`socket`, `threading`, `json`, `hashlib`, `subprocess`, `queue`, `os`, `unittest`), không cần cài package ngoài.
* **Mô tả tổng quan:** Socket-based VFS/Metadata Server and 3 Clients implementing NFS file handles, Close-to-Open TTL, and HDFS 2x chunks.
* **Sản phẩm phải nộp (Deliverables):** Server & client source code, RPC interaction console trace, design report.
* **Kiến trúc & yêu cầu kỹ thuật (Slide 38):**
  * Build a socket-based Server process (VFS/Metadata Manager) and 3 Client processes.
  1. Implement File Handle generation and VFS lookup table.
  2. Implement Close-to-Open consistency caching with `mtime` TTL validation.
  3. Implement HDFS 2x Chunk Replication across simulated DataNode storage directories.
  4. Log client/server RPC interaction traces to terminal console.
* **Sample Console Output Trace (Slide 39):**
  ```text
  [CLIENT_1] LOOKUP path='/docs/file.txt' -> Obtained FileHandle 0x8F92A1.
  [CLIENT_1] OPEN -> Fetched Attributes (mtime=17000000). Cached locally.
  [CLIENT_2] WRITE FileHandle 0x8F92A1 -> Modified server file (mtime=17000050).
  [CLIENT_1] READ -> TTL expired. Re-validated mtime (17000050 != 17000000). Local cache invalidated!
  [HDFS_MASTER] DataNode_2 failed! Re-replicating Chunk 104 to DataNode_3 (2x restored).
  ```
* **Tiêu chí chấm điểm (100,0% = 10 điểm):**
  * **NFS File Handle & RPC VFS Lookup Implementation (30%):** Opaque file handle generation and VFS path lookup table.
  * **Close-to-Open Caching & TTL Attribute Validation (30%):** Client caching with `mtime` TTL expiration and cache invalidation.
  * **HDFS Chunk Slicing & Replication Recovery (25%):** 2x chunk replication across simulated DataNodes and failure recovery.
  * **Code Quality, Documentation & Design Report (15%):** Clean socket architecture, trace logs, and concise report.

> Lưu ý: Đề bài không yêu cầu web dashboard nên bài nộp giữ đơn giản ở mức console/terminal log.

---

### 2. Cấu trúc thư mục

```text
.
├── config.py             # Cấu hình host, port (8888), replication factor (2x), chunk size (64B), TTL
├── server.py             # Tiến trình Server: TCP JSON-RPC, VFS Lookup, Metadata & HDFS Master/DataNodes
├── client.py             # Tiến trình Client: RPC Client, Close-to-Open cache & mtime TTL validation
├── run_demo.py           # Kịch bản tự động chạy 1 Server + 3 Client OS processes (khớp Slide 38 & 39)
├── test_system.py        # Bộ kiểm thử tự động 7 unit/integration tests
├── DESIGN_REPORT.md      # Báo cáo thiết kế chi tiết và đối chiếu rubric
├── README.md             # Thông tin bài nộp (A) & (B) và hướng dẫn cài đặt, chạy chương trình
├── logs/
│   └── sample_trace.txt  # Kết quả console execution trace thực tế
├── storage/              # Dữ liệu mẫu HDFS 2x chunk replication trên 3 DataNodes sau khi chạy demo
│   ├── datanode_1/
│   │   └── chunk_104.dat
│   ├── datanode_2/
│   │   └── chunk_104.dat
│   └── datanode_3/
│       └── chunk_104.dat
├── screenshots/          # Thư mục lưu ảnh chụp màn hình terminal minh chứng
└── .gitignore
```

---

### 3. Hướng dẫn cài đặt và thực thi chương trình

#### Bước 1: Yêu cầu môi trường
* **Python 3.10 trở lên** (đã chạy kiểm chứng trên Python 3.14.0).
* **Không cần `pip install` thư viện ngoài** (100% Python Standard Library).

#### Bước 2: Clone repository
```bash
git clone https://github.com/duongnqq/INT1405-Lab12-Distributed-File-System.git
cd INT1405-Lab12-Distributed-File-System
```

#### Bước 3: Chạy kịch bản Demo hoàn chỉnh (1 lệnh duy nhất)
```bash
python run_demo.py
```
Lệnh này tự động khởi chạy **1 tiến trình Server (`server.py`)** và **3 tiến trình Client độc lập (`CLIENT_1`, `CLIENT_2`, `CLIENT_3`)** giao tiếp qua TCP socket `127.0.0.1:8888`, thực hiện đầy đủ kịch bản Slide 39 và kiểm tra `chunk_104.dat` trên đĩa.

#### Bước 4: Chạy bộ kiểm thử tự động (7/7 tests)
```bash
python test_system.py
```

#### Bước 5 (Tùy chọn): Chạy thủ công trên nhiều cửa sổ Terminal
```bash
# Terminal 1 — Server
python server.py

# Terminal 2 — CLIENT_1 (interactive)
python client.py --id CLIENT_1 --interactive --ttl 2.0
# Gõ lần lượt: lookup /docs/file.txt  |  open /docs/file.txt

# Terminal 3 — CLIENT_2 (ghi file)
python client.py --id CLIENT_2 --action write --handle 0x8F92A1 --data "Updated content by CLIENT_2"

# Terminal 2 — đợi > 2s rồi gõ: read 0x8F92A1   |   fail DataNode_2

# Terminal 4 — CLIENT_3 (đọc kiểm chứng sau failover)
python client.py --id CLIENT_3 --action read --handle 0x8F92A1
```

---

### 4. Kết quả chạy thực tế (Console Output Trace)

File log đầy đủ: [`logs/sample_trace.txt`](logs/sample_trace.txt).

```text
======================================================================
 DISTRIBUTED FILE SYSTEM (NFS / HDFS PROTOCOL) SIMULATOR
 INT1405 - Lecture 12 (Slides 38 & 39) Multi-Process Lab Demo
======================================================================
[SERVER] Distributed File System Server listening on 127.0.0.1:8888
[SYSTEM] Spawned 1 Server (PID=22880) + 3 Clients (CLIENT_1 PID=36496, CLIENT_2 PID=17960, CLIENT_3 PID=3204).

--- [DEMO EXECUTION TRACE] ---
[CLIENT_1] LOOKUP path='/docs/file.txt' -> Obtained FileHandle 0x8F92A1.
[CLIENT_1] OPEN -> Fetched Attributes (mtime=17000000). Cached locally.
[CLIENT_2] WRITE FileHandle 0x8F92A1 -> Modified server file (mtime=17000050).
[CLIENT_1] READ -> TTL expired. Re-validated mtime (17000050 != 17000000). Local cache invalidated!
[HDFS_MASTER] DataNode_2 failed! Re-replicating Chunk 104 to DataNode_3 (2x restored).
[CLIENT_3] READ FileHandle 0x8F92A1 -> Verified data (51 bytes): 'Updated content by CLIENT_2 in distributed storage.'
--- [END TRACE] ---

======================================================================
 HDFS 2X CHUNK REPLICATION ON DISK VERIFICATION:
======================================================================
 Chunk Locations Map: {'104': ['DataNode_1', 'DataNode_3']}
 * DataNode_1 [ONLINE]: storage/datanode_1/
    └── chunk_104.dat (51 bytes) -> 'Updated content by CLIENT_2 in distribut...'
 * DataNode_2 [OFFLINE (FAILED)]: storage/datanode_2/
    └── chunk_104.dat (51 bytes) -> 'Updated content by CLIENT_2 in distribut...'
 * DataNode_3 [ONLINE]: storage/datanode_3/
    └── chunk_104.dat (51 bytes) -> 'Updated content by CLIENT_2 in distribut...'

All requirements satisfied successfully!
```

Kết quả kiểm thử tự động (`python test_system.py`): **7/7 tests OK** (kiểm tra File Handle & VFS lookup, cache hit/invalidation, TTL refresh, multi-chunk UTF-8 >64B không trùng `chunk_id`, tự động khôi phục 2x khi `DataNode_2` lỗi, xử lý an toàn khi mất toàn bộ bản sao, và trace đa tiến trình khớp Slide 39).

---

### 5. Báo cáo thiết kế

Xem chi tiết kiến trúc TCP JSON-RPC, mô hình File Handle `(volume_id, inode, generation)`, Close-to-Open caching, cắt khối byte UTF-8 và bảng đối chiếu rubric tại: [`DESIGN_REPORT.md`](DESIGN_REPORT.md).

---

### 6. Ảnh chụp màn hình minh chứng (Screenshots)

Đề bài không yêu cầu dashboard nên chỉ cần ảnh chụp màn hình **terminal**. Sau khi chụp và lưu ảnh vào thư mục [`screenshots/`](screenshots/README.md), bỏ comment các dòng bên dưới rồi commit & push:

<!--
#### 6.1. Kịch bản Demo đa tiến trình khớp Slide 39 (`python run_demo.py`)
![Demo Trace](screenshots/01_demo_trace.png)

#### 6.2. Kết quả kiểm thử tự động (`python test_system.py` — 7/7 OK)
![Unit Tests](screenshots/02_unit_tests.png)

#### 6.3. Chạy thủ công trên nhiều cửa sổ Terminal (tùy chọn)
![Multi Terminal](screenshots/03_multi_terminal.png)
-->

---

### 7. Tài liệu tham khảo

* Lê Hà Thanh. *INT1405 — Distributed Systems, Lecture 12: Distributed File Systems* (Slides 03, 05, 07, 08, 17, 18, 20, 38–39). Khoa CNTT 2, PTITHCM.
* Tanenbaum, A. S., & van Steen, M. *Distributed Systems: Principles and Paradigms* (2nd Edition), Chapter 11 — Distributed File Systems.
