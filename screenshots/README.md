# Thư mục lưu ảnh chụp màn hình minh chứng (Terminal Screenshots)

Đề bài không yêu cầu giao diện dashboard, chỉ cần chụp màn hình **terminal** sau khi chạy chương trình và lưu vào thư mục này với tên gợi ý:

| Tên tệp | Lệnh cần chụp | Mục đích minh chứng |
| :--- | :--- | :--- |
| `01_demo_trace.png` | `python run_demo.py` | 1 Server + 3 Client processes qua TCP socket, trace khớp Slide 39 và kiểm tra `chunk_104.dat` trên 3 DataNode |
| `02_unit_tests.png` | `python test_system.py` | Kết quả kiểm thử tự động 7/7 test cases `OK` (bao gồm multi-chunk UTF-8, TTL refresh/invalidation, failover) |
| `03_multi_terminal.png` *(tùy chọn)* | Mở các terminal chạy `server.py` và `client.py` | Minh chứng chạy thủ công đa tiến trình độc lập |

Sau khi lưu ảnh vào thư mục này, bỏ comment (`<!-- ... -->`) phần hiển thị ảnh ở mục **Ảnh chụp màn hình minh chứng** trong `README.md`, rồi `git add`, `git commit`, `git push`.
