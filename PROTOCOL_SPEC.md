# CLUSTER API PROTOCOL SPECIFICATION (v4.3 — Finalized)
## Track C: Fault-Tolerant Replicated Key-Value Store

Bản đặc tả giao diện lập trình ứng dụng (API Contract) và giao thức truyền thông **đã chốt thống nhất** giữa cả 3 thành phần: **Primary Coordinator Node (SV1)**, **Backup Replica Nodes (SV2)** và **Smart Client Middleware / Proxy (SV3)**.

### Nhật ký cập nhật v4.3

- **Phản hồi đọc có thêm `node_entry_id`**, request đọc có thêm hai tham số tuỳ chọn `after_version` / `after_entry_id` (Mục 2.2). Node trả `409 HISTORY_MISMATCH` nếu giữ bản ghi khác ở version phiên đã thấy. Nhờ vậy, sau khi Primary mất đĩa và cấp lại số version, Client không nhận giá trị cũ từ Backup đã phân kỳ. Client cũ không gửi tham số thì hành vi không đổi.
- **Backup `diverged` từ chối đọc** bằng `503 NODE_DIVERGED` (trước đây trả dữ liệu cục bộ), để phiên mới, chưa có mốc so sánh, cũng không đọc phải giá trị của lịch sử cũ.
- **Key/value không biểu diễn được bằng JSON chuẩn** (`NaN`, `Infinity`, surrogate lẻ) bị SmartKVClient/Proxy từ chối bằng `400`, trước đây là `504`.

### Nhật ký cập nhật v4.2 (Finalized)

- **Chính thức hóa `entry_id`, `commit_entry_id` và `prev_entry_id`** trên toàn bộ cụm (gỡ bỏ hoàn toàn trạng thái *ĐỀ XUẤT* của v4.1):
  - Primary (SV1) sinh `entry_id` duy nhất cho mỗi bản ghi ghi vào `primary_wal.jsonl`, truyền `entry_id`, `commit_entry_id`, `prev_entry_id` trong `/api/v1/replicate`, trả `entry_id` trong `/api/v1/catch-up` và gửi `commit_entry_id` trong `/api/v1/commit`.
  - Backup (SV2) xác thực nguyên tử toàn bộ tiền tố `pending[current_version + 1 .. target]` (đầy đủ liên tục + TTL + chuỗi `entry_id`/`prev_entry_id`) trước khi commit, và đẩy toàn bộ thao tác `fsync` xuống `run_in_executor` để không chặn `asyncio` event loop.
  - Primary sửa lỗi xả hàng đợi `ASYNC` và luôn đánh dấu `aborted_pending_version` trên mọi lệnh `SYNC`/`QUORUM` thất bại `503` (kể cả khi fail-fast với `acks == 1`).
- **Chuẩn hóa SV3 theo Fig. 3-10:** Tách lớp thư viện client-side `SmartKVClient` / `AsyncSmartKVClient` (`client_proxy/smart_client.py`) và để `client_proxy/proxy.py` làm HTTP Gateway bọc ngoài; hoàn thiện **Read-Through Local Cache** có TTL, giới hạn LRU, và bất biến **không giả mạo `node_version`** cho dữ liệu cũ.
- **Bổ sung endpoint debug tiêm lỗi có kiểm soát** (`/api/v1/debug/faults`, `/api/v1/debug/catchup`, `/api/v1/debug/state`) phục vụ kiểm thử E2E đa tiến trình và Demo Dashboard (cổng `8500`).

---

## 1. QUY ƯỚC CỔNG MẠNG & ĐỊNH DANH NODE

| Dịch vụ | Vai trò | `node_id` | Cổng (Port) | URL Nội bộ Docker | URL Máy chủ (Host) |
| :--- | :--- | :---: | :---: | :--- | :--- |
| **Primary Node** | Điều phối & Ghi (SV1) | `primary` | `8000` | `http://primary:8000` | `http://localhost:8000` |
| **Backup Node 1** | Bản sao dự phòng 1 (SV2) | `backup-1` | `8001` | `http://backup1:8001` | `http://localhost:8001` |
| **Backup Node 2** | Bản sao dự phòng 2 (SV2) | `backup-2` | `8002` | `http://backup2:8002` | `http://localhost:8002` |
| **Client Proxy** | HTTP Sidecar bọc `SmartKVClient` (SV3) | `proxy` | `8080` | `http://proxy:8080` | `http://localhost:8080` |
| **Demo Dashboard** | Giao diện Demo trực quan (tùy chọn) | `dashboard` | `8500` | `http://dashboard:8500` | `http://localhost:8500` |

---

## 2. API CỦA PRIMARY COORDINATOR NODE (SINH VIÊN 1)

### 2.1. Ghi dữ liệu (`POST /api/v1/write`)
* **Mục đích:** Tiếp nhận yêu cầu `PUT` hoặc `DELETE`, cấp phát `version` tăng đơn điệu toàn cục + `entry_id` duy nhất và điều phối nhân bản theo 3 chế độ (`SYNC`, `QUORUM`, `ASYNC`).
* **Request Body (JSON):**

    {
      "operation": "PUT",           // Bắt buộc: "PUT" hoặc "DELETE"
      "key": "user_101",            // Bắt buộc: Khóa dữ liệu (không rỗng)
      "value": "Nguyen Van A",      // Bắt buộc nếu là PUT (JSON chuẩn bất kỳ; NaN/Infinity/ký tự Unicode lỗi bị từ chối 400), null nếu DELETE
      "consistency": "QUORUM",      // Tuỳ chọn: "SYNC" (mặc định), "ASYNC", hoặc "QUORUM"
      "quorum_w": 2                 // Tuỳ chọn: Số node tối thiểu cần ACK khi chạy QUORUM (1 <= W <= N, mặc định W=2)
    }

* **Cơ chế chống phân kỳ dữ liệu đa lớp:**
  1. Mọi bản ghi đều có `entry_id` duy nhất lưu bền vững trong `primary_wal.jsonl`.
  2. Mọi lệnh `SYNC`/`QUORUM` thất bại `503` (bất kể `actual_acks == 1` hay `> 1`) đều đặt `aborted_pending_version = assigned_version`. Nếu lệnh kế tiếp ở cùng version là `ASYNC`, Primary hạ `commit_version = current_version` và yêu cầu worker gửi tường minh `POST /api/v1/commit {"commit_version": v, "commit_entry_id": entry_id}`.
  3. Khi gộp/xả hàng đợi `ASYNC` bị ứ đọng, cờ bảo vệ `poisoned_pending` luôn được bảo toàn cho bản ghi mới nhất; đồng thời mỗi gói `/replicate` mang kèm `prev_entry_id` và `commit_entry_id` để Backup xác thực chuỗi danh tính tuyệt đối.

* **Response Thành công (`200 OK`):**

    {
      "status": "SUCCESS",
      "version": 12,
      "entry_id": "primary-12-a1b2c3d4e5f6",
      "key": "user_101",
      "operation": "PUT",
      "value": "Nguyen Van A",
      "consistency": "QUORUM",
      "timestamp": 1728800020.123,
      "acks": 2,
      "replicated_nodes": ["primary", "backup-1"]
    }

* **Response Thất bại khi không đủ ACK ở chế độ `SYNC` / `QUORUM` (`503 Service Unavailable`):**

    {
      "detail": {
        "status": "WRITE_FAILED",
        "mode": "SYNC",
        "required_acks": 3,
        "actual_acks": 2,
        "replicated_nodes": ["primary", "backup-1"],
        "message": "Không đủ số node phản hồi ACK, thao tác đã được huỷ trên Primary."
      }
    }

### 2.2. Đọc dữ liệu (`GET /api/v1/read/{key:path}`)
* **Dùng chung cấu trúc JSON trả về cho cả Primary (SV1) và Backup (SV2).** Hỗ trợ khóa phân cấp dạng `orgs/ptit/users/101`.
* **Hỗ trợ Tombstone (Bia mộ):** Khi một `key` bị `DELETE` ở phiên bản `v`, hệ thống lưu `{"value": null, "version": v, "deleted": true}`.
* **Response (`200 OK`):**

    {
      "node_id": "primary",
      "key": "user_101",
      "value": "Nguyen Van A",
      "version": 8,                 // Phiên bản cập nhật gần nhất của riêng key này (0 nếu chưa từng tồn tại)
      "node_version": 12,           // Phiên bản tổng mới nhất ĐÃ COMMIT (current_version) của toàn Node
      "node_entry_id": "primary-12-9f8e7d6c5b4a", // entry_id của bản ghi tại node_version; null nếu chưa có hoặc là bản ghi định dạng cũ
      "found": true,                // false nếu chưa từng tồn tại hoặc đã bị DELETE
      "deleted": false              // true nếu key đã bị xóa bằng lệnh DELETE
    }

* **Kiểm tra cùng lịch sử (tuỳ chọn):** `?after_version={v}&after_entry_id={id}` là bản ghi mới nhất phiên đã thấy. Node đang giữ version `v` với `entry_id` khác thì trả **`409 Conflict`** (`{"detail": "HISTORY_MISMATCH"}`). Node chưa tới version `v`, hoặc bản ghi không có `entry_id`, thì bỏ qua kiểm tra này.

### 2.3. Phục hồi dữ liệu sau sự cố (`GET /api/v1/catch-up?from_version={v}`)
* **Mục đích:** Dành cho Backup gọi khi khởi động lại hoặc khi phát hiện khuyết version (gap) / không khớp `entry_id`. Trả về danh sách các bản ghi **đã commit** có `version > from_version`. Backup gửi `from_version = current_version - 1` để nhận lại cả bản ghi cuối nó đang giữ: nếu `entry_id` khác nhau thì hai bên có lịch sử khác nhau → Backup đánh dấu `diverged`, không áp dụng gì.
* **Response (`200 OK`):**

    {
      "current_primary_version": 12,
      "missed_count": 2,
      "entries": [
        {
          "version": 11,
          "commit_version": 10,
          "operation": "PUT",
          "key": "user_101",
          "value": "Nguyen Van A",
          "timestamp": 1728800010.0,
          "entry_id": "primary-11-9f8e7d6c5b4a"
        },
        {
          "version": 12,
          "commit_version": 11,
          "operation": "DELETE",
          "key": "temp_key",
          "value": null,
          "timestamp": 1728800020.0,
          "entry_id": "primary-12-a1b2c3d4e5f6"
        }
      ]
    }

### 2.4. Kiểm tra sức khỏe (`GET /api/v1/health`)
* **Response (`200 OK`):**

    {
      "status": "ALIVE",            // "ALIVE", "CATCHING_UP" hoặc "DEGRADED"
      "node_id": "primary",
      "role": "PRIMARY",            // "PRIMARY" hoặc "BACKUP"
      "current_version": 12
    }

*(Primary còn trả kèm `backups` và mở thêm `GET /api/v1/debug/state` phục vụ kiểm thử / Demo Dashboard.)*

---

## 3. API CỦA BACKUP REPLICA NODES (SINH VIÊN 2)

### 3.1. Nhận bản sao — Pha Prepare (`POST /api/v1/replicate`)
* **Request Body từ Primary gửi xuống Backup:**

    {
      "version": 8,
      "commit_version": 7,          // Version lớn nhất mà Primary ĐÃ COMMIT tính đến lúc gửi gói tin này
      "operation": "PUT",
      "key": "user_101",
      "value": "Nguyen Van A",
      "timestamp": 1728800020.0,
      "entry_id": "primary-8-112233445566",
      "commit_entry_id": "primary-7-aabbccddeeff",
      "prev_entry_id": "primary-7-aabbccddeeff"
    }

  *(Với `SYNC`/`QUORUM`: `commit_version == version - 1`, `commit_entry_id == prev_entry_id`. Với `ASYNC` thông thường: `commit_version == version`, `commit_entry_id == entry_id`, `prev_entry_id` là ID của version `v - 1` đã commit.)*

* **Quy trình xử lý nguyên tử tại Backup:**
  1. **Bước 1 (Xác thực nguyên tử tiền tố `pending`):** Kiểm tra toàn bộ dải `[current_version + 1 .. min(commit_version, incoming_v - 1)]`:
     - Phải có đủ mọi version liên tiếp (không có gap), còn hạn `PENDING_TTL`, và khớp chuỗi `commit_entry_id` / `prev_entry_id`.
     - Nếu thiếu bất kỳ version nào (`GAP`) hoặc lệch danh tính (`STALE`): **không commit dở dang**, hủy tiền tố không hợp lệ và chuyển sang `/catch-up`.
     - Chỉ khi toàn bộ tiền tố hợp lệ mới ghi xuống `backup_wal.jsonl` (qua `run_in_executor` + `os.fsync()`) và cập nhật `storage` + `current_version`.
  2. **Bước 2:** Kiểm tra `incoming_v` so với `current_version`:
     - `incoming_v <= current_version`: Bản ghi trùng lặp → Bỏ qua và trả `ACK`. Nếu `entry_id` khác bản đã commit ở version đó → trả `503 NACK` với `ENTRY_MISMATCH` (không đánh dấu phân kỳ, vì có thể chỉ là gói đến muộn của lần ghi đã huỷ).
     - `incoming_v == current_version + 1`: Nếu `prev_entry_id` khác `entry_id` đã commit ở `current_version` thì hai bên có lịch sử khác nhau → đánh dấu `diverged`, trả `503 NACK` với `DIVERGED`. Ngược lại đặt vào `pending[incoming_v]` (ghi đè pending rác cũ nếu có). Nếu `commit_version >= incoming_v` (`ASYNC`), commit luôn xuống WAL (qua `run_in_executor`) và `storage`. Trả `ACK`.
     - `incoming_v > current_version + 1` (Gap): Gọi `GET /api/v1/catch-up?from_version={current_version - 1}` (xem 2.3) ở ngoài Lock mạng (chờ tối đa `REPLICATE_CATCHUP_DEADLINE`, mặc định 1.5s), nạp bù theo lô (`_append_batch` qua `run_in_executor`), xử lý `entry` hiện tại rồi trả `ACK`.
  3. Nếu không lấp được gap hoặc Backup đã phân kỳ (`DIVERGED`), trả `503 NACK`.

* **Response Thành công (`200 OK`):**

    {
      "status": "ACK",
      "node_id": "backup-1",
      "applied_version": 8
    }

* **Response Từ chối (`503 Service Unavailable`):**

    {
      "status": "NACK",
      "node_id": "backup-1",
      "reason": "GAP_NOT_FILLED",   // "GAP_NOT_FILLED", "CATCHING_UP", "DIVERGED", "ENTRY_MISMATCH", "FAULT_INJECTED"
      "current_version": 7
    }

### 3.2. Xác nhận Commit — Pha Commit (`POST /api/v1/commit`)
* **Request Body:**

    {
      "commit_version": 8,
      "commit_entry_id": "primary-8-112233445566"
    }

* **Hành vi tại Backup:** Áp dụng quy trình xác thực tiền tố nguyên tử từ `current_version + 1` đến `commit_version`. Nếu thiếu pending hoặc `entry_id` không khớp `commit_entry_id`, Backup trả `COMMITTED` và kích hoạt catch-up nền để lấy bản ghi chuẩn từ Primary. Commit lặp hoặc `commit_version <= current_version` là lũy đẳng (idempotent).
* **Response (`200 OK`):**

    {
      "status": "COMMITTED",
      "node_id": "backup-1",
      "commit_version": 8
    }

### 3.3. Đọc dữ liệu từ Backup (`GET /api/v1/read/{key:path}`)
* Trả về JSON giống hệt Mục 2.2 (`node_version` chỉ tính các bản ghi đã commit).
* `CATCHING_UP`: trả **`503 Service Unavailable`** (`{"detail": "NODE_CATCHING_UP"}`).
* `diverged = true`: trả **`503`** (`{"detail": "NODE_DIVERGED"}`); dữ liệu cũ vẫn nằm trong WAL và `GET /api/v1/debug/state`.
* `DEGRADED` mà chưa phân kỳ (mất liên lạc Primary): trả `200 OK` từ dữ liệu cục bộ kèm `node_version` thật. Trạng thái `DEGRADED` xuất hiện sau `PRIMARY_FAILURES_BEFORE_DEGRADED` lần liên tiếp mất liên lạc với Primary (mặc định 5) hoặc khi phân kỳ (`diverged = true`): Primary báo version thấp hơn version Backup đang có lúc gửi request, hoặc giữ `entry_id` khác ở cùng version. Cờ này chỉ mất khi khởi động lại; muốn Backup lấy lại dữ liệu từ Primary thì phải xoá `DATA_DIR` của nó.
* Mọi trạng thái trả `200` đều áp dụng kiểm tra `HISTORY_MISMATCH` của Mục 2.2; lớp này chặn dữ liệu cũ trong khoảng thời gian Backup chưa kịp tự phát hiện phân kỳ.
* `ALIVE`: phục vụ đọc và nhân bản bình thường.

### 3.4. Đồng bộ định kỳ (Anti-Entropy) & Endpoint Debug
* Backup kiểm tra `GET /api/v1/health` của Primary theo chu kỳ `SYNC_INTERVAL` (mặc định 5 giây) và tự catch-up nếu bị tụt hậu.
* Các endpoint debug (không thuộc đường dữ liệu client):
  * `GET /api/v1/debug/state`: trả `status`, `current_version`, `pending`, `key_count`, `wal_path`, `diverged`, `last_catchup`, `faults`, `storage` (tối đa 50 khóa gần nhất).
  * `POST /api/v1/debug/faults`: cấu hình động `replicate_delay_ms`, `read_delay_ms`, `fail_replicate`, `fail_read` phục vụ kiểm thử E2E và Demo Dashboard. Chỉ hoạt động khi Backup chạy với `ENABLE_FAULT_INJECTION=1`; mặc định trả `403 FAULT_INJECTION_DISABLED`.
  * `POST /api/v1/debug/catchup`: kích hoạt catch-up ngay lập tức (hữu ích khi demo).

---

## 4. THƯ VIỆN SMART CLIENT (FIG. 3-10) & HTTP PROXY (SINH VIÊN 3)

### 4.1. Kiến trúc Hai Lớp (Library + HTTP Sidecar)
1. **Thư viện Client-Side Middleware (`client_proxy/smart_client.py` — đúng Tanenbaum Fig. 3-10):**
   - Cung cấp `SmartKVClient` (đồng bộ) và `AsyncSmartKVClient` (bất đồng bộ) cho phép ứng dụng Client gọi trực tiếp `put(key, value, consistency=...)`, `delete(key, consistency=...)`, `get(key, bypass_cache=False)` và `get_with_meta(key)` mà không cần biết cấu trúc cụm phía dưới.
2. **HTTP Sidecar / Gateway (`client_proxy/proxy.py`, cổng `8080`):**
   - Bọc ngoài `AsyncSmartKVClient`, quản lý nhiều phiên (`X-Session-ID` hoặc query `session_id`) với giới hạn LRU `MAX_SESSIONS` (mặc định `1000`). Các lệnh đọc trạng thái `GET /api/v1/health` và `GET /api/v1/session` không cấp phát phiên mới (chống rò rỉ RAM).
   - Endpoints:
     * `POST /api/v1/write`
     * `GET /api/v1/read/{key:path}` (hỗ trợ `?bypass_cache=true`, `?cache_mode=read_through|fallback`, hoặc header `Cache-Control: no-cache`)
     * `GET /api/v1/health`, `GET /api/v1/session`, `DELETE /api/v1/session`, `GET /api/v1/stats`
   - Response headers chẩn đoán: `X-Session-ID`, `X-Proxy-Source` (`local_cache` / `backup` / `primary`), `X-Proxy-Node`, `X-Required-Version`, `X-Stale-Rejected`, `X-Failover-Count`, `X-Cache-Hit`.

### 4.2. Quy tắc Nhất quán, Local Cache (TTL + LRU) & Failover
1. **Theo dõi Phiên:** Duy trì `last_written_version`, `last_read_version` và `local_cache` (LRU tối đa `CACHE_MAX_SIZE`, mỗi mục lưu `value`, `version`, `node_version`, `deleted`, `cached_at`).
2. **Khi Ghi (`PUT` / `DELETE`):** Gửi lên Primary. Nếu `200 OK`, cập nhật `last_written_version`, ghi write-through vào `local_cache` (bao gồm Tombstone khi `DELETE`) với `node_version = version` của chính lệnh ghi đó. Chỉ khi `version == prev_required_version + 1` (không có ghi ngoài xen giữa) thì các mục cache khác còn hạn mới được nâng `node_version = version`; ngược lại giữ nguyên `node_version` cũ.
   * Nếu `version` nhận về không lớn hơn `required_version` lúc gửi thì Primary đã mất lịch sử cũ: xoá phiên và cache rồi bắt đầu lại từ lệnh ghi này.
   * `400`: key/value không hợp lệ hoặc không biểu diễn được bằng JSON chuẩn, lệnh ghi chưa được gửi.
   * `503 PRIMARY_UNREACHABLE`: không kết nối được Primary, lệnh ghi chắc chắn chưa được nhận.
   * `504 WRITE_OUTCOME_UNKNOWN`: đã gửi nhưng mất phản hồi (quá `WRITE_TIMEOUT`); Primary có thể đã commit. Phiên không ghi nhận version này nên RYW không bao phủ lệnh ghi đó; Client cần đọc lại để xác minh.
   * Không gửi `X-Session-ID`/`session_id` thì mọi request dùng chung phiên `"default"`. Phiên bị loại do vượt `MAX_SESSIONS` mất đảm bảo nhất quán và bắt đầu lại từ 0.
3. **Khi Đọc (`GET`):**
   * Tính `required_version = max(last_written_version, last_read_version)`.
   * Gửi kèm `after_version` / `after_entry_id` của bản ghi mới nhất phiên đã thấy, nếu biết `entry_id` của nó. Node trả `409` được xử lý như node lỗi: chuyển sang node kế tiếp.
   * **Bước 0 (Read-Through Cache):** Nếu `cache_mode == "read_through"` và không `bypass_cache`, kiểm tra `local_cache[key]`. Chỉ hit khi **còn hạn `CACHE_TTL`** VÀ **`cached.node_version >= required_version`** (0 network RTT).
   * **Bước 1 (Backup Round-Robin & Failover):** Gọi lần lượt các Backup (`timeout = READ_TIMEOUT`, mặc định `2.0s`). Nếu timeout / lỗi mạng / HTTP `503` → tự động Failover sang Backup kế tiếp. Backup vừa timeout/mất kết nối được cho nghỉ 5 giây: xếp sau cả Primary để các lần đọc sau không phải chờ timeout lại (vẫn được tính vào `X-Failover-Count`). Nếu `node_version < required_version` → từ chối dữ liệu cũ (`stale_rejections += 1`) để bảo vệ **Read-Your-Writes** và **Monotonic Reads**.
   * **Bước 2 (Fallback Primary):** Nếu các Backup lỗi hoặc đều cũ hơn `required_version`, gọi trực tiếp Primary và kiểm tra `node_version >= required_version`.
   * **Bước 3 (Fallback `local_cache` nghiêm ngặt):** Nếu cả Backup và Primary đều không trả được dữ liệu hợp lệ, chỉ dùng `local_cache[key]` khi **còn hạn TTL** VÀ **`cached.node_version >= required_version`** (trả về `node_version` thật, **tuyệt đối không giả mạo `node_version`** cho dữ liệu cũ). Nếu không đạt → trả `503 READ_FAILED`.
