# ADR 0005 – Redis (idempotency, cache số dư) và thông báo realtime

Trạng thái: đã triển khai (giai đoạn 5).

## Bối cảnh

Giai đoạn 5 thêm ba thứ ngoài luồng Kafka chính: chống tạo trùng transfer khi client retry HTTP, cache số dư cho UI, và đẩy trạng thái realtime lên FE. Cả ba phải không làm hỏng tính đúng đắn của saga (ADR 0002, 0003).

## Quyết định

### 1. Idempotency-Key của `POST /api/transfers`

- Header `Idempotency-Key` **bắt buộc** (1..100 ký tự); thiếu → `400`.
- Key Redis: `idem:transfer:{key}`. Claim bằng `SET ... NX EX 86400` (24h) với state `in-progress`; sau commit DB ghi đè thành `completed` (kèm response để replay), TTL 24h mới. `in-progress` cũng sống 24h: lease ngắn hết hạn sau khi đã commit sẽ cho retry tạo transfer thứ hai.
- Request hash = SHA-256 của `from|to|amount:F2`. Kết quả khi key đã tồn tại:
  - cùng hash, `completed` → **replay**: `202` + header `Idempotent-Replayed: true`, cùng `transferId`;
  - cùng hash, `in-progress` → `409`;
  - khác hash → `422`.
- Lỗi **trước** commit → xoá key (`ReleaseAsync`) để client retry ngay. Crash giữa chừng thì key nằm lại tới hết TTL (retry nhận 409, không bao giờ tạo bản trùng).
- Redis chết → **fail closed**: `503`, client retry sau với cùng key. Fail open có thể trừ tiền hai lần, nên chọn phía an toàn.
- Redis chỉ là **front guard best-effort**: nằm ngoài DB transaction nên "claim → commit → mark completed" không atomic; Redis còn có thể mất key (không persistence, failover, eviction). Phía sau, inbox + unique index ledger vẫn chặn một transfer bị trừ hai lần, nhưng chỉ idempotency key mới chặn một request HTTP bị retry tạo ra transfer **thứ hai**.

### 2. Cache số dư (Account Service)

- Cache-aside cho `GET /api/accounts/{id}`: key `account:{id}`, TTL 60s; header `X-Cache: HIT|MISS` (để học).
- Evict **sau khi DB commit** trong handler trừ/cộng/hoàn tiền. Xoá trước commit thì một GET xen giữa sẽ đọc số dư cũ từ DB và nạp lại cache cho cả TTL.
- Vẫn còn cửa sổ stale nhỏ (GET đọc DB trước commit nhưng SET sau lệnh xoá; hoặc xoá thất bại), giới hạn bởi TTL 60s.
- Cache **không bao giờ** dùng để quyết định tiền: kiểm tra số dư là `UPDATE` có điều kiện trong Postgres (ADR 0002). Cache chỉ phục vụ UI.
- Lỗi Redis được nuốt (log Warning): GET rơi về DB, handler Kafka không bao giờ fail/retry/vào DLQ vì cache.

### 3. Notification Service (SignalR)

- Hub có group `all` (mọi connection tự vào) và `account:{id}` (client gọi Subscribe/Unsubscribe). Group nằm trong bộ nhớ một process, không có Redis backplane: đủ cho một instance.
- Consume `account.debited`, `account.credit-failed`, `transfer.completed`, `transfer.failed`; mỗi topic một consumer, group riêng `notification-service.<topic>`.
- **Không có inbox**: push trùng chấp nhận được (Kafka giao lại, hoặc SignalR gửi nhiều lần nếu connection ở cả `all` lẫn `account:{id}`); UI gộp theo `transferId`.
- `AutoOffsetReset.Latest` (khác phần còn lại của dự án dùng Earliest): group mới không replay lịch sử để khỏi bắn hàng nghìn thông báo cũ. Gotcha: partition **chưa có offset commit** sẽ bắt đầu lại ở latest khi khởi động, nên event phát sinh lúc service tắt (trước lần commit đầu tiên) bị bỏ qua. Chấp nhận cho thông báo vì UI refetch dữ liệu; **không** được dùng cho consumer nghiệp vụ.
- Các status trung gian (`DEBITED`, `REFUNDING`) và cuối (`COMPLETED`, `FAILED`) đi qua topic khác nhau nên có thể tới lệch thứ tự: **UI không được hạ cấp trạng thái** (đã `COMPLETED`/`FAILED` thì bỏ qua update trung gian đến muộn).

### 4. Retry topic dùng chung nhiều group

`<t>.retry` đặt theo topic gốc và có nhiều group cùng consume (ví dụ `account.debited`: transfer-service và notification-service), nên worker retry lọc theo header `x-consumer-group`, chỉ xử lý message của group mình. Xem phần "Bổ sung" cuối ADR 0004.

## Hệ quả

- Mỗi service Redis dùng một `IConnectionMultiplexer` singleton, `AbortOnConnectFail=false`, timeout ngắn, `BacklogPolicy.FailFast`.
- Notification Service không đụng Redis; cache chỉ do Account Service ghi/xoá.
- Cấu trúc mới: `web/` (React + Vite + `@microsoft/signalr`), `tools/DlqReplay/` (công cụ replay DLQ, ADR 0004 mục 7).

## Câu hỏi mở

1. **Idempotency bền vững**: thêm cột unique `transfers.idempotency_key` ghi trong cùng transaction với insert transfer (Postgres là nguồn sự thật, Redis chỉ giữ vai trò fast path). Chưa làm ở MVP.
2. Notification Service chạy nhiều instance cần Redis backplane (hoặc Azure SignalR) cho group.
3. Rate limit mỗi tài khoản (PLAN mục 6, tuỳ chọn) chưa làm.
