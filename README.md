# Fault-Tolerant Replicated Key-Value Store
> **Course:** Distributed Systems (INT1405) — Semester 1, 2026-2027  
> **Topic:** Track C — Fault-Tolerant Replicated Key-Value Store  

A distributed key-value storage cluster that replicates data across multiple storage nodes to provide high availability, crash recovery via custom Write-Ahead Logging (JSONL + `fsync`), protection against replica divergence via chained `entry_id`/`commit_entry_id`/`prev_entry_id`, configurable consistency guarantees (`SYNC`, `QUORUM`, `ASYNC`), a client-side middleware library (`SmartKVClient` — Tanenbaum Fig. 3-10), and a live Web Demo Dashboard.

---

## 1. PHÂN CÔNG VAI TRÒ THÀNH VIÊN (MODULE OWNERSHIP)

| Thành viên | Vai trò đảm nhận | Thư mục mã nguồn | Nhiệm vụ chính |
| :--- | :--- | :--- | :--- |
| **Sinh viên 1** | **Primary Coordinator Node & Write Protocol** | `primary_node/` | Tiếp nhận `PUT/DELETE`, cấp phát `version` tăng đơn điệu + `entry_id` duy nhất, quản lý WAL (`primary_wal.jsonl`) qua `run_in_executor`, điều phối nhân bản (`SYNC`, `QUORUM` early-return + late-commit, `ASYNC` FIFO Queue chống poisoned pending) và API Catch-Up. |
| **Sinh viên 2** | **Backup Replica Nodes & Catch-Up Recovery** | `backup_node/` | Lưu trữ bền vững (`backup_wal.jsonl`, ghi `fsync` qua `run_in_executor`), xác thực nguyên tử toàn bộ tiền tố `pending` theo chuỗi `entry_id`/`prev_entry_id`, phát hiện gap/phân kỳ (`DIVERGED`), tự động Catch-Up sau crash và đồng bộ chống entropy định kỳ. |
| **Sinh viên 3** | **Smart Client Middleware (Fig. 3-10) & Proxy** | `client_proxy/` | Thư viện client-side `SmartKVClient` / `AsyncSmartKVClient` (`smart_client.py`) và HTTP Sidecar (`proxy.py`): đảm bảo **Read-Your-Writes** & **Monotonic Reads**, **Local Read-Through Cache** (TTL + LRU + Tombstone, không giả mạo `node_version`) và tự động Failover. |
| **Demo & Test** | **Dashboard Trực quan & Bộ Kiểm thử E2E** | `demo_ui/`, `tests/` | Web Dashboard (cổng `8500`) nhúng trực tiếp `AsyncSmartKVClient` để trình diễn so sánh Raw Read vs Smart Client; bộ 118 test đơn vị + tích hợp 4 tiến trình thật (`test_e2e_full_cluster.py`) và benchmark phục hồi. |

---

## 2. CẤU TRÚC THƯ MỤC DỰ ÁN

```text
Fault-Tolerant-Replicated-Key-Value-Store/
├── docker-compose.yml            # Khởi động cả cụm: Primary, 2 Backups, Proxy, Demo Dashboard
├── PROTOCOL_SPEC.md              # Đặc tả giao thức API chuẩn hoá (v4.2 Finalized)
├── README.md                     # Tài liệu giới thiệu & hướng dẫn chạy
│
├── primary_node/                 # [SV1] Primary Coordinator Node (Port 8000)
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── config.py
│   ├── replication.py
│   └── main.py
│
├── backup_node/                  # [SV2] Backup Replica Node (Port 8001, 8002)
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── config.py
│   ├── node.py
│   └── main.py
│
├── client_proxy/                 # [SV3] Smart Client Library (Fig. 3-10) & HTTP Proxy (Port 8080)
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── config.py
│   ├── smart_client.py           # Thư viện client-side SmartKVClient / AsyncSmartKVClient
│   └── proxy.py                  # HTTP Sidecar / Gateway bọc ngoài SmartKVClient
│
├── demo_ui/                      # Web Demo Dashboard (Port 8500)
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── app.py
│   └── index.html
│
└── tests/                        # Bộ kiểm thử đơn vị, tích hợp 4 tiến trình thật & benchmark
    ├── conftest.py
    ├── cluster_harness.py        # Quản lý cụm 4 tiến trình thật (Primary, B1, B2, Proxy)
    ├── test_primary_comprehensive.py
    ├── test_backup_node.py
    ├── test_backup_cluster.py
    ├── test_proxy_comprehensive.py
    ├── test_demo_dashboard.py
    ├── test_e2e_full_cluster.py  # Kiểm thử E2E 4 tiến trình thật (không mock)
    ├── bench_recovery.py         # Benchmark phục hồi & độ trễ đọc
    ├── bench_latency.py          # Đo độ trễ ghi/đọc theo từng chế độ nhất quán
    ├── stress_consistency.py     # Phá cụm ngẫu nhiên, đo Read-Your-Writes / Monotonic Reads
    ├── mock_backup.py
    └── mock_client.py
```

---

## 3. QUY ƯỚC CỔNG MẠNG & ĐẶC TẢ API

Chi tiết đầy đủ tại 👉 **[PROTOCOL_SPEC.md](PROTOCOL_SPEC.md)** (v4.2 Finalized).

* **Primary Node:** `http://localhost:8000` (Swagger: `http://localhost:8000/docs`)
* **Backup Node 1:** `http://localhost:8001`
* **Backup Node 2:** `http://localhost:8002`
* **Client Proxy (HTTP Sidecar):** `http://localhost:8080`
* **Demo Web Dashboard:** `http://localhost:8500`

### Sử dụng trực tiếp thư viện Client-Side Middleware (`SmartKVClient` — Fig. 3-10)

```python
from client_proxy.smart_client import SmartKVClient

with SmartKVClient(
    primary_url="http://localhost:8000",
    backup_urls=["http://localhost:8001", "http://localhost:8002"],
    cache_mode="read_through",
    cache_ttl=5.0,
) as kv:
    kv.put("orgs/ptit/user/01", {"name": "An"}, consistency="ASYNC")
    item, meta = kv.get_with_meta("orgs/ptit/user/01")
    print(item["value"], meta.source, meta.cache_hit)
```

---

## 4. HƯỚNG DẪN KHỞI CHẠY & KIỂM THỬ

### Cách 1: Chạy toàn bộ cụm bằng Docker Compose (Khuyên dùng khi Demo)

```bash
# 1. Build và khởi chạy ngầm cả 5 containers (Primary, 2 Backups, Proxy, Dashboard)
docker compose up --build -d

# 2. Mở giao diện Demo Dashboard trên trình duyệt
#    http://localhost:8500

# 3. Chạy kiểm thử nhanh qua script client
python tests/mock_client.py

# 4. Dừng cụm (thêm -v nếu muốn xoá sạch WAL volume để reset version về 0)
docker compose down -v
```

Nếu báo `Bind for ...:8080 failed: port is already allocated` (cổng 8080 đã bị chương trình khác, kể cả Docker Desktop, chiếm), đổi cổng Proxy trên máy: `PROXY_PORT=18080 docker compose up --build -d` (PowerShell: `$env:PROXY_PORT=18080; docker compose up --build -d`). Dashboard đổi tương tự bằng `DASHBOARD_PORT`.

### Cách 2: Chạy bộ kiểm thử tự động toàn diện bằng Python (`pytest`)

Yêu cầu **Python ≥ 3.10**.

```powershell
# Tạo môi trường ảo và cài thư viện kiểm thử
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r tests/requirements.txt

# Chạy toàn bộ 118 bài test (Unit + Mock + Cụm 3 node + E2E 4 tiến trình thật)
.\.venv\Scripts\python.exe -m pytest tests -v

# Chỉ chạy bộ E2E 4 tiến trình thật (không mock)
.\.venv\Scripts\python.exe -m pytest tests/test_e2e_full_cluster.py -v

# Chạy benchmark phục hồi và độ trễ đọc
.\.venv\Scripts\python.exe tests/bench_recovery.py --sizes 10,100
```

### Cách 3: Chạy trực tiếp 5 tiến trình trên máy local (không Docker)

Mở 5 terminal PowerShell tại thư mục gốc repo:

```powershell
# Terminal 1: Primary
$env:NODE_ID="primary"; $env:PORT="8000"; $env:REPLICAS="http://127.0.0.1:8001,http://127.0.0.1:8002"; $env:DATA_DIR="data/primary"; .\.venv\Scripts\python.exe primary_node/main.py

# Terminal 2: Backup 1
$env:NODE_ID="backup-1"; $env:PORT="8001"; $env:PRIMARY_URL="http://127.0.0.1:8000"; $env:DATA_DIR="data/backup-1"; $env:ENABLE_FAULT_INJECTION="1"; .\.venv\Scripts\python.exe backup_node/main.py

# Terminal 3: Backup 2
$env:NODE_ID="backup-2"; $env:PORT="8002"; $env:PRIMARY_URL="http://127.0.0.1:8000"; $env:DATA_DIR="data/backup-2"; $env:ENABLE_FAULT_INJECTION="1"; .\.venv\Scripts\python.exe backup_node/main.py

# Terminal 4: Client Proxy
$env:PORT="8080"; $env:PRIMARY_URL="http://127.0.0.1:8000"; $env:BACKUP_URLS="http://127.0.0.1:8001,http://127.0.0.1:8002"; .\.venv\Scripts\python.exe client_proxy/proxy.py

# Terminal 5: Demo Dashboard (http://localhost:8500)
$env:PORT="8500"; $env:PRIMARY_URL="http://127.0.0.1:8000"; $env:BACKUP_URLS="http://127.0.0.1:8001,http://127.0.0.1:8002"; $env:PROXY_URL="http://127.0.0.1:8080"; .\.venv\Scripts\python.exe demo_ui/app.py
```

---

## 5. BIẾN MÔI TRƯỜNG CẤU HÌNH CHÍNH

| Thành phần | Biến môi trường | Mặc định | Mô tả |
| :--- | :--- | :--- | :--- |
| **Primary** | `DEFAULT_QUORUM_W`, `REPLICATE_TIMEOUT`, `MAX_ASYNC_QUEUE_SIZE` | `2`, `2.0s`, `1000` | Ngưỡng Quorum mặc định, timeout đợi ACK, giới hạn queue ASYNC. |
| **Backup** | `CATCHUP_HTTP_TIMEOUT`, `REPLICATE_CATCHUP_DEADLINE`, `SYNC_INTERVAL`, `CATCHUP_DELAY_MS`, `PENDING_TTL`, `ENABLE_FAULT_INJECTION` | `5.0s`, `1.5s`, `5.0s`, `0ms`, `3.0s`, `0` | Timeout catch-up, chu kỳ anti-entropy, độ trễ mô phỏng catch-up, và bật API tiêm lỗi (`1` khi demo/kiểm thử; `docker-compose.yml` đã bật sẵn). |
| **Proxy / SV3** | `READ_TIMEOUT`, `WRITE_TIMEOUT`, `CACHE_MODE`, `CACHE_TTL`, `CACHE_MAX_SIZE`, `MAX_SESSIONS` | `2.0s`, `5.0s`, `read_through`, `5.0s`, `1000`, `1000` | Timeout failover, chế độ read-through cache, TTL & giới hạn LRU. |
