# CLUSTER API PROTOCOL SPECIFICATION (v4.1)
## Track C: Fault-Tolerant Replicated Key-Value Store

Bản đặc tả giao diện lập trình ứng dụng (API Contract) và giao thức truyền thông chuẩn hoá giữa 3 thành phần: **Primary Coordinator Node (SV1)**, **Backup Replica Nodes (SV2)** và **Smart Client Proxy (SV3)**.

### Nhật ký cập nhật v4.1

- Bổ sung hành vi NACK, xử lý pending cũ, trạng thái Backup, đồng bộ định kỳ và API debug theo phần Backup đã triển khai.
- Primary gửi `entry_id` (mỗi lần ghi một UUID, lưu trong WAL và trả qua `/catch-up`) và `commit_entry_id` (ID của entry tại `commit_version`) trong `/replicate` và `/commit`. Backup vẫn chấp nhận bản ghi không có ID (WAL cũ).
- Client Proxy: ghi mất phản hồi sau khi đã gửi trả `504 WRITE_OUTCOME_UNKNOWN`; giới hạn số phiên (`MAX_SESSIONS`, LRU) và số khóa `local_cache` mỗi phiên (`MAX_CACHE_ENTRIES`).

---

## 1. QUY ƯỚC CỔNG MẠNG & ĐỊNH DANH NODE

| Dịch vụ | Vai trò | `node_id` | Cổng (Port) | URL Nội bộ Docker | URL Máy chủ (Host) |
| :--- | :--- | :---: | :---: | :--- | :--- |
| **Primary Node** | Điều phối & Ghi (SV1) | `primary` | `8000` | `http://primary:8000` | `http://localhost:8000` |
| **Backup Node 1** | Bản sao dự phòng 1 (SV2) | `backup-1` | `8001` | `http://backup1:8001` | `http://localhost:8001` |
| **Backup Node 2** | Bản sao dự phòng 2 (SV2) | `backup-2` | `8002` | `http://backup2:8002` | `http://localhost:8002` |
| **Client Proxy** | Middleware Client (SV3) | `proxy` | `8080` | `http://proxy:8080` | `http://localhost:8080` |

---

## 2. API CỦA PRIMARY COORDINATOR NODE (SINH VIÊN 1)

### 2.1. Ghi dữ liệu (`POST /api/v1/write`)
* **Mục đích:** Tiếp nhận yêu cầu `PUT` hoặc `DELETE`, cấp phát `version` tăng đơn điệu và điều phối nhân bản theo 3 chế độ (`SYNC`, `QUORUM`, `ASYNC`).
* **Request Body (JSON):**

    {
      "operation": "PUT",           // Bắt buộc: "PUT" hoặc "DELETE"
      "key": "user_101",            // Bắt buộc: Khóa dữ liệu (không rỗng)
      "value": "Nguyen Van A",      // Bắt buộc nếu là PUT (hỗ trợ chuỗi/số/bool/JSON), để null nếu là DELETE
      "consistency": "QUORUM",      // Tuỳ chọn: "SYNC" (mặc định), "ASYNC", hoặc "QUORUM"
      "quorum_w": 2                 // Tuỳ chọn: Số node tối thiểu cần ACK khi chạy QUORUM (1 <= W <= N, mặc định W=2)
    }

* **Lưu ý bảo vệ Split-Brain (`503 -> ASYNC`):** Nếu một lệnh `SYNC`/`QUORUM` ở phiên bản `v` thất bại (`503`) sau khi đã có Backup kịp lưu `pending[v]` và ngay sau đó Client ghi `ASYNC` ở phiên bản `v`, Primary sẽ gửi `commit_version = v - 1` kèm `POST /api/v1/commit {"commit_version": v}` theo sau để Backup ghi đè bản ghi cũ thay vì commit nhầm dữ liệu đã huỷ.

* **Response Thành công (`200 OK`):**

    {
      "status": "SUCCESS",
      "version": 12,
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

### 2.2. Đọc dữ liệu (`GET /api/v1/read/{key}`)
* **Dùng chung một cấu trúc JSON trả về cho cả Primary (SV1) và Backup (SV2).** (Primary hỗ trợ cả khóa phân cấp dạng `users/101/profile` thông qua `{key:path}`).
* **Hỗ trợ Tombstone (Bia mộ):** Khi một `key` bị `DELETE` ở phiên bản `v`, hệ thống lưu dấu `{"value": null, "version": v, "deleted": true}` thay vì xóa trắng khỏi bộ nhớ.
* **Response (`200 OK`):**

    {
      "node_id": "primary",
      "key": "user_101",
      "value": "Nguyen Van A",
      "version": 8,                 // Phiên bản cập nhật gần nhất của riêng key này (0 nếu chưa từng tồn tại)
      "node_version": 12,           // Phiên bản tổng mới nhất ĐÃ COMMIT (current_version) của toàn Node
      "found": true,                // false nếu chưa từng tồn tại hoặc đã bị DELETE
      "deleted": false              // true nếu key đã bị xóa bằng lệnh DELETE
    }

### 2.3. Phục hồi dữ liệu sau sự cố (`GET /api/v1/catch-up?from_version={v}`)
* **Mục đích:** Dành cho Backup gọi khi khởi động lại hoặc khi phát hiện bị khuyết version (gap). Trả về danh sách các bản ghi **đã commit** có `version > from_version`.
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
          "timestamp": 1728800010.0
        },
        {
          "version": 12,
          "commit_version": 11,
          "operation": "DELETE",
          "key": "temp_key",
          "value": null,
          "timestamp": 1728800020.0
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

Với Backup, `status` có ngữ nghĩa cụ thể tại mục 3.3. Proxy phải dựa vào `node_version` để kiểm tra Read-Your-Writes và Monotonic Reads; `status` không thay thế phép so phiên bản.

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
      "entry_id": "optional-primary-entry-id",
      "commit_entry_id": "optional-committed-entry-id"
    }

  *(Lưu ý: Với `SYNC`/`QUORUM`, `commit_version` bằng version đã commit liền trước. Với `ASYNC`, Primary đã commit trước khi gửi nên `commit_version == version`. Hai trường ID là tuỳ chọn về mặt cú pháp; Primary luôn gửi, riêng `commit_entry_id` bị bỏ khi entry ở `commit_version` không có ID (WAL cũ hoặc `commit_version = 0`).)*
* **Quy trình xử lý tại Backup:**
  1. **Bước 1:** Áp dụng tiền tố liên tục trong `pending` đến `min(commit_version, incoming_v - 1)` vào `backup_wal.jsonl` và `storage` trước, đồng thời nâng `current_version`. Khi đến version đích, Backup kiểm tra `PENDING_TTL` và `commit_entry_id` nếu các trường này được gửi.
  2. **Bước 2:** Kiểm tra `incoming_v = entry["version"]` so với `current_version` (đã commit):
     * `incoming_v <= current_version`: Bản ghi trùng lặp -> Bỏ qua và trả `ACK`.
     * `incoming_v == current_version + 1`: Đặt vào `pending[incoming_v]` (ghi đè nếu có bản `pending` cũ bị huỷ của lần 503 trước). Nếu `commit_version >= incoming_v` (`ASYNC`), áp dụng luôn xuống WAL và `storage`. Trả `ACK`.
     * `incoming_v > current_version + 1` (Nhảy cóc version): Gọi `GET /api/v1/catch-up?from_version={current_version}` ở ngoài Lock mạng, nạp bù các bản ghi đã commit vào WAL/`storage`, xử lý `entry` hiện tại rồi trả `ACK` nếu đã lấp được gap.
  3. Nếu không lấp được gap, Backup trả NACK; trong `/replicate`, Backup chỉ chờ tác vụ catch-up tối đa `REPLICATE_CATCHUP_DEADLINE` (mặc định 1.5 giây). Primary hiện chờ ACK tối đa 2 giây.
  4. Pending đã chờ quá `PENDING_TTL` (mặc định 3 giây) bị bỏ và Backup lấy lại dữ liệu chuẩn từ Primary. Đây là heuristic: pending cũ vẫn có thể bị commit nếu commit đến trong cửa sổ TTL.
* **Response từ Backup về Primary (`200 OK`):**

    {
      "status": "ACK",
      "node_id": "backup-1",
      "applied_version": 8
    }

* **Response từ chối (`503 Service Unavailable`):**

    {
      "status": "NACK",
      "node_id": "backup-1",
      "reason": "GAP_NOT_FILLED",
      "current_version": 7
    }

  `reason` hiện có thể là `GAP_NOT_FILLED`, `CATCHING_UP` (đã chạm deadline khi tác vụ catch-up vẫn chạy), hoặc `DIVERGED` (Primary báo version thấp hơn lịch sử đã lưu của Backup). Bản ghi trùng version được ACK nếu Backup chưa bị phân kỳ.

> **Định danh lần ghi:** Lệnh SYNC/QUORUM bị 503 không ghi WAL và version được dùng lại, nên Backup có thể giữ `pending[v]` của lần ghi đã huỷ. Khi commit tới `v` qua `/replicate` hoặc `/commit`, Backup so `commit_entry_id` với `entry_id` của `pending[v]`; khác nhau thì bỏ pending đó và catch-up bản chuẩn từ Primary. Thiếu một trong hai ID thì Backup bỏ qua kiểm tra (chỉ còn `PENDING_TTL`).

### 3.2. Xác nhận Commit — Pha Commit (`POST /api/v1/commit`)
* **Mục đích:** Ngay sau khi Primary gom đủ ACK và commit thành công một lệnh `SYNC` hoặc `QUORUM`, Primary bắn ngầm thông báo này sang các Backup.
* **Request Body:**

    {
      "commit_version": 8,
      "commit_entry_id": "optional-committed-entry-id"
    }

* **Hành vi tại Backup:** Áp dụng tiền tố liên tục từ `current_version + 1` đến `commit_version`; dừng ở version bị thiếu, không nhảy qua gap. Nếu thiếu pending hoặc phát hiện pending đã cũ, Backup vẫn trả `COMMITTED` rồi bắt đầu catch-up nền. Commit đến muộn hoặc commit có version không lớn hơn `current_version` được bỏ qua (idempotent). Khi Backup đã phân kỳ, commit không thay đổi trạng thái và không khởi chạy catch-up.
* **Response (`200 OK`):**

    {
      "status": "COMMITTED",
      "node_id": "backup-1",
      "commit_version": 8
    }

> `commit_entry_id` là `entry_id` của entry ở `commit_version` (xem Mục 3.1).

### 3.3. Đọc dữ liệu từ Backup (`GET /api/v1/read/{key}`)
* Trả về JSON giống hệt Mục 2.2 (`node_version` chỉ tính các bản ghi đã commit).
* `CATCHING_UP`: khi catch-up đang diễn ra, trả về **`503 Service Unavailable`** (`{"detail": "NODE_CATCHING_UP"}`).
* `DEGRADED`: trả `200 OK` từ dữ liệu cục bộ và kèm `node_version` thật. Trạng thái này xuất hiện sau `PRIMARY_FAILURES_BEFORE_DEGRADED` lần liên tiếp không liên lạc được Primary (mặc định 5), hoặc khi phát hiện Primary có version thấp hơn Backup. Sau khi phát hiện phân kỳ, Backup giữ `DEGRADED` đến khi tiến trình khởi động lại; không nhận replicate và không áp dụng catch-up.
* `ALIVE`: Backup sẵn sàng đọc và xử lý replicate bình thường.

SV3 cần dựa vào `node_version`, không dựa vào `status`, để bảo đảm Read-Your-Writes và Monotonic Reads.

### 3.4. Đồng bộ định kỳ (anti-entropy)

Backup gọi `GET /api/v1/health` của Primary theo chu kỳ `SYNC_INTERVAL` (mặc định 5 giây). Nếu Primary có version mới hơn, Backup gọi catch-up để nạp các bản ghi đã commit còn thiếu. Vòng lặp cũng tiếp tục thử catch-up khi Backup đang `CATCHING_UP` hoặc `DEGRADED`; Backup đã phân kỳ không áp dụng thêm dữ liệu.

### 3.5. Trạng thái debug (`GET /api/v1/debug/state`)

Endpoint này chỉ phục vụ kiểm thử và debug, không thuộc API contract cho Proxy hay Client.

    {
      "status": "ALIVE",
      "current_version": 12,
      "pending": [],
      "key_count": 4,
      "wal_path": "data/backup_wal.jsonl",
      "diverged": false,
      "last_catchup": {
        "time": 1728800020.123,
        "entries_applied": 2,
        "primary_version": 12,
        "last_error": null
      }
    }

`diverged` cho biết Backup đã phát hiện lịch sử của Primary thấp hơn WAL cục bộ hay chưa. Giá trị này chỉ được đặt trong tiến trình hiện tại và reset khi tiến trình khởi động lại.

---

## 4. API & QUY TẮC NHẤT QUÁN TẠI CLIENT PROXY (SINH VIÊN 3)

### 4.1. Các Endpoint của Client Proxy (`Port 8080`)
* **`POST /api/v1/write`:** Chuyển tiếp yêu cầu `PUT` / `DELETE` tới `POST {PRIMARY_URL}/api/v1/write` (giữ nguyên định dạng Request/Response như Mục 2.1). Hỗ trợ tuỳ chọn header `X-Session-ID` hoặc query `session_id` (mặc định `"default"`).
* **`GET /api/v1/read/{key}`:** Định tuyến đọc thông minh qua các Backup Node (Round-Robin) kèm kiểm tra tính nhất quán và Failover, trả về định dạng JSON chuẩn như Mục 2.2.
* **`GET /api/v1/health`:** Kiểm tra trạng thái Proxy (`{"status": "ALIVE", "node_id": "proxy", "role": "PROXY", "current_version": ..., "last_written_version": ..., "last_read_version": ..., "primary_url": ..., "backups": [...]}`).
* **`GET /api/v1/session` & `DELETE /api/v1/session`:** Truy vấn hoặc đặt lại trạng thái phiên (`last_written_version`, `last_read_version`, `local_cache`) và bộ đếm thống kê phục vụ kiểm thử.
* **`GET /api/v1/stats`:** Trả về thống kê chi tiết (`total_writes`, `total_reads`, `backup_hits`, `primary_hits`, `cache_hits`, `stale_rejections`, `backup_failovers`, `primary_fallbacks`, `stale_rejection_rate`).

### 4.2. Quy tắc Đảm bảo Nhất quán & Failover
1. **Theo dõi Phiên (Session Tracking):** Lưu `last_written_version`, `last_read_version` và `local_cache` (hỗ trợ cả Tombstone khi `DELETE`).
2. **Khi Ghi (`PUT` / `DELETE`):** Gửi lên `POST {PRIMARY_URL}/api/v1/write`. Nếu nhận `200 OK`, cập nhật `last_written_version = max(last_written_version, resp["version"])` và lưu vào `local_cache`. Nếu lỗi (`400` / `503`), giữ nguyên trạng thái phiên và trả lỗi về Client.
   * `503 PRIMARY_UNREACHABLE`: không kết nối được Primary, lệnh ghi chắc chắn chưa được nhận.
   * `504 WRITE_OUTCOME_UNKNOWN`: đã gửi nhưng mất phản hồi (quá `WRITE_TIMEOUT`); Primary có thể đã commit. Phiên không ghi nhận version này nên RYW không bao phủ lệnh ghi đó; Client cần đọc lại để xác minh.
   * Không gửi `X-Session-ID`/`session_id` thì mọi request dùng chung phiên `"default"`. Proxy giữ tối đa `MAX_SESSIONS` phiên (bỏ phiên ít dùng nhất, phiên bị bỏ mất đảm bảo nhất quán và bắt đầu lại từ 0) và `MAX_CACHE_ENTRIES` khóa trong `local_cache` mỗi phiên.
3. **Khi Đọc (`GET`):**
   * Tính phiên bản tối thiểu cần đạt: `required_version = max(last_written_version, last_read_version)`.
   * Gọi `GET /api/v1/read/{key}` tới các Backup Node theo thứ tự Round-Robin (`timeout = 2.0s`).
   * **Failover:** Nếu Backup timeout hoặc trả về `503` -> Thử Backup còn lại hoặc gọi thẳng vào Primary.
   * **Kiểm tra Read-Your-Writes & Monotonic Reads:** So sánh trường **`"node_version"`** của node trả về với `required_version`:
     * Nếu `resp["node_version"] < required_version`: Từ chối dữ liệu cũ, thử Backup tiếp theo hoặc gọi đọc trực tiếp từ Primary (hoặc lấy từ `local_cache` nếu Primary không khả dụng).
     * Nếu `resp["node_version"] >= required_version`: Hợp lệ -> Cập nhật `last_read_version = max(last_read_version, resp["node_version"])`, đồng bộ `local_cache` và trả kết quả cho Client.
