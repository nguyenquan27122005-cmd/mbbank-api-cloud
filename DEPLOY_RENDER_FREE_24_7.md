# Hướng dẫn deploy API MB Bank Free 24/24 ($0/tháng, không cần thẻ)

Dùng **`thedtvn/MBBank` (`mbbank-lib`)** — mã hóa thuần Python (`NativeBackend`: AES-GCM + TOTP) + giải captcha ONNX local (`mb-capcha-ocr`), **không cần Chrome/Playwright, không cần Redis, không cần container captcha riêng**.

> **Lưu ý bảo mật:** Toàn bộ ví dụ dưới đây dùng placeholder `<...>`. Không commit `.env` hay mật khẩu/khóa thật lên GitHub.

---

## 1. Kiến trúc tổng quan ($0/tháng, chạy 24/24)

| Thành phần | Dịch vụ | Hạn mức Free | Vai trò |
| :--- | :--- | :--- | :--- |
| **MB Reader API + Polling + Webhook** | **Render Web Service** | Free (`0.1 CPU`, `512 MB RAM`, 750h/tháng, Singapore) | Chạy `Dockerfile` (Python 3.12 + FastAPI + `mbbank-lib`, 1 worker, ~120–180 MB RAM). |
| **Ledger + Outbox chống trùng** | **Aiven PostgreSQL 18** | Free (`Free-1-1gb`, 24/24 trọn đời) | Lưu `transactions`, `outbox`, `baseline`, `live_since`, `conflicts` bền vững qua mọi lần restart Render. |
| **Keepalive 24/7** | **Cloudflare Workers** | Free (Cron `*/10 * * * *`) | Ping `/health/live` mỗi 10 phút để Render Free không sleep sau 15 phút rảnh. |

---

## 2. Bước 1 — Chuẩn bị PostgreSQL Free trên Aiven

- **Nếu bạn đã có sẵn Aiven Free từ Sub2API:** có thể tạo thêm 1 database riêng tên `mbbank_ledger` trên cùng instance đó (tab **Databases → Add database**), rồi đổi `/defaultdb` ở cuối Service URI thành `/mbbank_ledger`.
- **Nếu tạo mới:** vào `https://console.aiven.io` → **Customize plan and cloud** → `PostgreSQL` → Tier **`Free`** (`$0`) → Cloud **`Asia Pacific`** → Plan **`Free-1-1gb`**.
- Lấy `Service URI`:
  ```text
  postgres://avnadmin:<AIVEN_PASSWORD>@<AIVEN_HOST>:<AIVEN_PORT>/mbbank_ledger?sslmode=require
  ```

---

## 3. Bước 2 — Tạo 2 khóa bí mật riêng & đẩy code lên Render Free

1. Sinh 2 khóa ngẫu nhiên riêng biệt (mỗi khóa >= 32 ký tự) trên PowerShell:
   ```powershell
   -join ((1..48) | ForEach-Object { '{0:x}' -f (Get-Random -Maximum 16) })
   ```
   *(Chạy 2 lần để lấy `BANK_API_KEY` và `MB_MANAGEMENT_KEY` khác nhau.)*

2. Đẩy thư mục `mbbank-api-cloud` lên một **GitHub Private Repository**.
3. Vào `https://dashboard.render.com` → **New → Web Service** → chọn repo vừa tạo:
   - **Region**: `Singapore (Southeast Asia)`
   - **Language / Runtime**: `Docker`
   - **Instance Type**: chọn đúng **`$0 / month — Free`**
   - **Health Check Path**: `/health/live`
4. **Ở lần deploy đầu tiên (chưa cần nhập mật khẩu MB vội!)**, chỉ nạp các biến ENV sau để test IP trước:
   ```dotenv
   PORT=3000
   LOG_LEVEL=INFO
   BANK_API_KEY=<YOUR_BANK_API_KEY>
   MB_MANAGEMENT_KEY=<YOUR_MB_MANAGEMENT_KEY>
   DATABASE_URL=postgres://avnadmin:<AIVEN_PASSWORD>@<AIVEN_HOST>:<AIVEN_PORT>/mbbank_ledger?sslmode=require
   POLL_INTERVAL_SEC=12
   POLL_BOOST_INTERVAL_SEC=4
   POLL_NOW_MIN_GAP_SEC=2
   LOOKBACK_DAYS=1
   MB_CAPTCHA_RETRY_TIMES=4
   MB_ENCRYPTION_BACKEND=native
   ```
5. Bấm **Deploy Web Service** và chờ chuyển sang **Live**.

---

## 4. Bước 3 — Test IP Render Singapore với MB Bank (không cần mật khẩu)

Chạy lệnh sau trên Windows PowerShell:

```powershell
curl.exe -sS https://<YOUR_APP>.onrender.com/health/live
curl.exe -sS -H "Authorization: Bearer <YOUR_BANK_API_KEY>" https://<YOUR_APP>.onrender.com/probe/mb
```

- **Nếu trả về `{"ok": true, "http_status": 200, "has_captcha_image": true, ...}`:**
  IP Render Singapore qua được MB Bank trực tiếp → **chạy $0/tháng trọn đời không cần proxy!**
- **Nếu trả về `http_status: 403` hoặc `428` (`blocked_reason` báo cần VN proxy):**
  Thêm biến `MB_PROXY_URL=http://<user>:<pass>@<vn_proxy_host>:<port>` trên Render rồi gọi lại `/probe/mb` đến khi `ok: true`.

---

## 5. Bước 4 — Nạp tài khoản MB Bank, kiểm tra `observe`, rồi bật `live`

1. Trên Render → **Environment**, bổ sung:
   ```dotenv
   MB_USERNAME=<TEN_DANG_NHAP_MB>
   MB_PASSWORD=<MAT_KHAU_MB>
   MB_ACCOUNT_NO=<SO_TAI_KHOAN_NHAN_TIEN>
   WEBHOOK_URL=https://<YOUR_WORKER_DOMAIN>/webhook/mbbank
   WEBHOOK_TOKEN=<YOUR_PRIVATE_CALLBACK_TOKEN>
   ```
   *(Service mặc định khởi động ở chế độ `observe` — lần đọc đầu tạo `baseline` với `credit_eligible=false`, tuyệt đối không cộng tiền giao dịch cũ.)*

2. Gắn 4 secret kết nối trên Cloudflare Worker shop (chạy tại thư mục project Cloudflare Worker):
   ```powershell
   npx --no-install wrangler secret put MB_API_BASE_URL --config wrangler.prepare.toml
   npx --no-install wrangler secret put MB_API_KEY --config wrangler.prepare.toml
   npx --no-install wrangler secret put MB_API_MANAGEMENT_KEY --config wrangler.prepare.toml
   npx --no-install wrangler secret put MB_API_WEBHOOK_TOKEN --config wrangler.prepare.toml
   ```
   - `MB_API_BASE_URL`: `https://<YOUR_APP>.onrender.com`
   - `MB_API_KEY`: khớp `BANK_API_KEY` trên Render
   - `MB_API_MANAGEMENT_KEY`: khớp `MB_MANAGEMENT_KEY` trên Render
   - `MB_API_WEBHOOK_TOKEN`: khớp `WEBHOOK_TOKEN` trên Render

3. Sau khi Render deploy lại ~30 giây, kiểm tra trạng thái:
   ```powershell
   curl.exe -sS -H "Authorization: Bearer <YOUR_BANK_API_KEY>" https://<YOUR_APP>.onrender.com/api/public/bank/v1/status
   ```
   Kỳ vọng: `"bank_connected": true`, `"login_state": "authenticated"`, `"baseline_ready": true`, `"mode": "observe"`.

4. Xem thử danh sách giao dịch đã đồng bộ vào Aiven PostgreSQL:
   ```powershell
   curl.exe -sS -H "Authorization: Bearer <YOUR_BANK_API_KEY>" "https://<YOUR_APP>.onrender.com/api/public/bank/v1/transactions?limit=10"
   ```

5. Khi mọi thứ khớp đúng tài khoản và webhook shop đã sẵn sàng, bật chế độ `live` (ghi `live_since` theo UTC hiện tại):
   ```powershell
   curl.exe -sS -X POST -H "X-Management-Key: <YOUR_MB_MANAGEMENT_KEY>" https://<YOUR_APP>.onrender.com/internal/manage/actions/enable-live
   ```

### Điều khiển 2 chiều API MB Bank + SePay ngay trong Telegram Bot
- `/bank` — Xem trạng thái API MB Bank + SePay kèm nút bấm 1 chạm.
- `/bank off` (hoặc `/bankoff`) — Tắt API MB Bank + nhả phiên đăng nhập ngay để bạn vào app MB điện thoại; SePay tự động nhận tiền nạp thay thế.
- `/bank off 15` — Tắt API MB Bank trong 15 phút rồi tự bật lại.
- `/bank on` (hoặc `/bankon`) — Bật lại API MB Bank làm chủ đạo (SePay vẫn giữ làm dự phòng, đảm bảo chỉ cộng tiền 1 lần duy nhất).

---

## 6. Bước 5 — Bật Cloudflare Worker Cron giữ thức 24/7

1. Vào **Cloudflare Dashboard → Compute (Workers & Pages) → Create application → Hello World** (ví dụ đặt tên `mbbank-keepalive`).
2. Dán toàn bộ nội dung file `cf-keepalive-worker.js`, thay `<YOUR_APP>` bằng tên Render của bạn → **Deploy**.
3. Vào **Settings → Trigger events → Cron triggers → Add** → nhập `*/10 * * * *` (mỗi 10 phút).
4. Mở URL Worker, thấy `{"ok":true,"status":200,...}` là hoàn tất.

---

## 7. Tối ưu tốc độ nhận tiền (3–5 giây) khi khách tạo QR / chuyển khoản

Mặc định khi không có khách nạp, service quét mỗi **12 giây** (vẫn nhanh gấp đôi mức 20 giây cũ, và bỏ qua DB query khi không có giao dịch mới). Khi vừa phát hiện tiền vào, webhook được đánh thức và bắn về shop trong **< 5ms** trên kết nối HTTP keep-alive có sẵn.

Để khách nhận tiền **nhanh nhất có thể (~3–5 giây sau khi bấm chuyển khoản)** mà vẫn không spam MB Bank 24/7:

1. **Khi khách bấm "Nạp tiền" / hiện mã VietQR trên shop:** shop gọi bất đồng bộ (fire-and-forget):
   ```http
   POST https://<YOUR_APP>.onrender.com/api/public/bank/v1/boost
   Authorization: Bearer <YOUR_BANK_API_KEY>
   Content-Type: application/json

   {"seconds": 180}
   ```
   → Tự động tăng tốc vòng quét lên **4 giây/lần** trong 3 phút (có thể hạ `POLL_BOOST_INTERVAL_SEC=3` nếu muốn), hết thời gian tự hạ về 12 giây.

2. **Khi khách bấm nút "Tôi đã chuyển khoản" (tùy chọn):** shop gọi:
   ```http
   POST https://<YOUR_APP>.onrender.com/api/public/bank/v1/poll-now
   Authorization: Bearer <YOUR_BANK_API_KEY>
   ```
   → Quét MB Bank **ngay lập tức** (có chống spam tối thiểu 2 giây giữa 2 lần quét) và bắn webhook tức thì nếu có tiền vào.

---

## 8. Hợp đồng Webhook & Lưu ý sự cố

- Payload webhook gửi về `WEBHOOK_URL` giữ đúng hợp đồng `HUONG_DAN_CODE_MBBANK.md`:
  ```json
  {
    "token": "<WEBHOOK_TOKEN>",
    "payment": {
      "transaction_id": "mbbank-FT...",
      "amount": 50000,
      "content": "NAP123456",
      "date": "2026-11-12T03:00:00Z",
      "account_receiver": "0123456789",
      "gate": "MBBANK",
      "cashflow_version": "mbbank-vnd-signed-v1",
      "credit_eligible": true
    }
  }
  ```
- Shop cần trả HTTP `200` với `{"success": true}` để outbox đánh dấu `delivered`.
- Nếu MB Bank đổi thuật toán mã hóa `TOTP_KEY` khiến `NativeBackend` báo `GW649`: cài thêm `mbbank-lib[wasm]` trong `requirements.txt` và đổi `MB_ENCRYPTION_BACKEND=wasm`.
- Nếu gặp `invalid_credentials` hoặc `locked`: service **tự dừng hẳn không thử lại nữa** để tránh bị MB khóa tài khoản; sửa mật khẩu trong Render ENV rồi gọi `POST /internal/manage/actions/resume`.
