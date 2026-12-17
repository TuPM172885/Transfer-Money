# Hướng dẫn sử dụng – Transfer Money

Tài liệu này hướng dẫn cài đặt, chạy và dùng app chuyển tiền trên máy local: giao diện web, REST API,
công cụ vận hành (Kafka UI, DLQ replay) và các thí nghiệm Kafka.

Muốn hiểu *vì sao* hệ thống được thiết kế như vậy, đọc [PLAN.md](PLAN.md), các ADR trong [adr/](adr/)
và các bài học trong [learning/](learning/README.md).

## Mục lục

1. [Tổng quan](#1-tổng-quan)
2. [Yêu cầu cài đặt](#2-yêu-cầu-cài-đặt)
3. [Khởi động nhanh](#3-khởi-động-nhanh)
4. [Dùng giao diện web](#4-dùng-giao-diện-web)
5. [Dùng REST API](#5-dùng-rest-api)
6. [Theo dõi Kafka](#6-theo-dõi-kafka)
7. [Xử lý message lỗi: retry, DLQ và replay](#7-xử-lý-message-lỗi-retry-dlq-và-replay)
8. [Chạy test](#8-chạy-test)
9. [Chạy thí nghiệm](#9-chạy-thí-nghiệm)
10. [Cấu hình](#10-cấu-hình)
11. [Dừng và dọn dẹp](#11-dừng-và-dọn-dẹp)
12. [Xử lý sự cố](#12-xử-lý-sự-cố)

---

## 1. Tổng quan

```
 Trình duyệt (React, :5173)
     │  REST                      │ SignalR (realtime)
     ▼                            ▼
 TransferService (:5001)     NotificationService (:5003)
     │  outbox ─► Kafka ◄─────────┘ (chỉ đọc)
     ▼            ▲  │
 transfer_db      │  ▼
             AccountService (:5002) ─► account_db
                         │
                       Redis (idempotency key, cache số dư)
```

| Thành phần | Cổng | Vai trò |
|---|---|---|
| TransferService | 5001 | Nhận lệnh chuyển tiền, điều phối saga, lưu trạng thái giao dịch |
| AccountService | 5002 | Quản lý tài khoản và số dư, trừ/cộng/hoàn tiền, sổ cái (ledger) |
| NotificationService | 5003 | Đọc event từ Kafka và đẩy trạng thái lên trình duyệt qua SignalR |
| Web (Vite) | 5173 | Giao diện React |
| Kafka | 9092 | Message broker (KRaft, 1 broker) |
| Kafka UI | 8080 | Xem topic, message, consumer group, lag |
| PostgreSQL | 5432 | Hai database: `transfer_db`, `account_db` |
| Redis | 6379 | Idempotency key cho POST chuyển tiền, cache số dư |

**Vòng đời một giao dịch:**

| Trạng thái | Ý nghĩa |
|---|---|
| `PENDING` | Đã nhận lệnh, chờ trừ tiền tài khoản nguồn |
| `DEBITED` | Đã trừ tiền nguồn, chờ cộng tiền tài khoản đích |
| `REFUNDING` | Cộng tiền đích thất bại, đang hoàn tiền về nguồn |
| `COMPLETED` | Thành công (trạng thái cuối) |
| `FAILED` | Thất bại, kèm `failureReason` (trạng thái cuối) |

Luồng thành công: `PENDING → DEBITED → COMPLETED`.
Trừ tiền bị từ chối: `PENDING → FAILED`.
Cộng tiền thất bại: `PENDING → DEBITED → REFUNDING → FAILED`, tiền được hoàn về nguồn.

Các `failureReason` có thể gặp: `INSUFFICIENT_FUNDS` (không đủ tiền), `ACCOUNT_NOT_FOUND`,
`ACCOUNT_NOT_ACTIVE` (tài khoản bị khoá), `INVALID_REQUEST`.

---

## 2. Yêu cầu cài đặt

| Công cụ | Phiên bản | Kiểm tra |
|---|---|---|
| Docker + Docker Compose v2 | mới | `docker compose version` |
| .NET SDK | 10 | `dotnet --version` |
| Node.js + npm | 20 trở lên | `node --version` |
| `make`, `bash` | – | Trên Windows dùng WSL2 hoặc Git Bash |
| `curl`, `jq` | – | Cần cho ví dụ API và script thí nghiệm |

Các cổng ở mục 1 phải đang trống.

---

## 3. Khởi động nhanh

```bash
git clone https://github.com/TuPM172885/Transfer-Money.git
cd Transfer-Money
```

**Bước 1. Hạ tầng** (Kafka, Kafka UI, Postgres, Redis và 31 topic):

```bash
make up
```

Lệnh chờ mọi container healthy rồi tạo topic. Kiểm tra bằng `make topics` hoặc mở <http://localhost:8080>.

**Bước 2. Build backend** (một lần):

```bash
dotnet build TransferMoney.slnx
```

**Bước 3. Chạy 3 service**, mỗi service một terminal:

```bash
dotnet run --project src/TransferService
```

```bash
dotnet run --project src/AccountService
```

```bash
dotnet run --project src/NotificationService
```

Lần chạy đầu, mỗi service tự tạo bảng (migration). AccountService tự tạo 4 tài khoản demo.
Kiểm tra sức khoẻ:

```bash
curl http://localhost:5001/health
```

```bash
curl http://localhost:5002/health
```

```bash
curl http://localhost:5003/health
```

**Bước 4. Chạy giao diện web:**

```bash
cd web
npm install
npm run dev
```

Mở <http://localhost:5173>.

**Tài khoản demo:**

| Chủ | Id | Số dư ban đầu | Trạng thái |
|---|---|---|---|
| Alice | `11111111-1111-1111-1111-111111111111` | 1000 | ACTIVE |
| Bob | `22222222-2222-2222-2222-222222222222` | 500 | ACTIVE |
| Carol | `33333333-3333-3333-3333-333333333333` | 0 | ACTIVE |
| Dave | `44444444-4444-4444-4444-444444444444` | 300 | LOCKED |

Dave bị khoá để bạn thử luồng hoàn tiền.

---

## 4. Dùng giao diện web

Giao diện có ba phần: danh sách tài khoản, form chuyển tiền và lịch sử giao dịch.

**Chuyển tiền:**
1. Chọn tài khoản nguồn, tài khoản đích, nhập số tiền (lớn hơn 0, tối đa 2 chữ số thập phân).
2. Bấm **Gửi**. Giao dịch hiện ngay ở trạng thái `PENDING`.
3. Trạng thái tự cập nhật qua SignalR (`DEBITED` → `COMPLETED`) mà không cần tải lại trang.
   Góc màn hình có chỉ báo kết nối realtime (connecting / connected / reconnecting / disconnected).
   Nếu NotificationService tắt, web tự kết nối lại khi service chạy lại.

**Các tình huống nên thử:**

| Thử | Kết quả mong đợi |
|---|---|
| Alice → Bob 100 | `COMPLETED`, Alice 900, Bob 600 |
| Carol → Bob 50 (Carol có 0) | `FAILED`, lý do `INSUFFICIENT_FUNDS` |
| Bob → Dave 100 (Dave bị khoá) | `DEBITED` → `REFUNDING` → `FAILED`, số dư Bob trở lại như cũ |
| Bấm **Gửi lại cùng key** | Server trả lại kết quả cũ, không tạo giao dịch mới |

**Sổ cái (ledger):** chọn một tài khoản để xem các bút toán `DEBIT`, `CREDIT`, `REFUND`.
Tổng ledger luôn khớp với số dư.

**Idempotency trên web:** mỗi lần bấm **Gửi** tạo một `Idempotency-Key` mới. Nếu lỗi mạng hoặc server trả 503,
bấm lại sẽ dùng lại đúng key đó, nên không bao giờ chuyển tiền hai lần.

---

## 5. Dùng REST API

### 5.1 Tài khoản (AccountService, `http://localhost:5002`)

| Method | Đường dẫn | Mô tả |
|---|---|---|
| GET | `/api/accounts` | Danh sách tài khoản |
| GET | `/api/accounts/{id}` | Một tài khoản. Header `X-Cache: HIT` hoặc `MISS` cho biết số dư đọc từ cache hay DB |
| GET | `/api/accounts/{id}/ledger` | Sổ cái của tài khoản |
| POST | `/api/accounts` | Tạo tài khoản: `{ "ownerName": "...", "initialBalance": 100 }` |

```bash
curl -s http://localhost:5002/api/accounts | jq
```

```bash
curl -s -X POST http://localhost:5002/api/accounts -H "Content-Type: application/json" -d '{"ownerName":"Eve","initialBalance":250}' | jq
```

```bash
curl -si http://localhost:5002/api/accounts/11111111-1111-1111-1111-111111111111 | grep -i x-cache
```

Cache số dư sống 60 giây và bị xoá ngay sau mỗi lần số dư thay đổi. Cache chỉ dùng để hiển thị;
quyết định trừ tiền luôn đọc từ DB.

### 5.2 Chuyển tiền (TransferService, `http://localhost:5001`)

| Method | Đường dẫn | Mô tả |
|---|---|---|
| POST | `/api/transfers` | Tạo lệnh chuyển. **Bắt buộc** header `Idempotency-Key` (1–100 ký tự) |
| GET | `/api/transfers/{id}` | Trạng thái một giao dịch |
| GET | `/api/transfers?accountId=&limit=` | Lịch sử, mới nhất trước; lọc theo tài khoản nguồn hoặc đích |

Tạo lệnh chuyển:

```bash
curl -si -X POST http://localhost:5001/api/transfers -H "Content-Type: application/json" -H "Idempotency-Key: $(uuidgen)" -d '{"fromAccountId":"11111111-1111-1111-1111-111111111111","toAccountId":"22222222-2222-2222-2222-222222222222","amount":100}'
```

Kết quả: `202 Accepted` với `{ "transferId": "...", "status": "PENDING" }` và header `Location`.
`202` nghĩa là lệnh đã được ghi nhận, chưa phải đã chuyển xong. Hỏi trạng thái:

```bash
curl -s http://localhost:5001/api/transfers/<transferId> | jq
```

**Mã trả về của POST:**

| Mã | Khi nào | Nên làm gì |
|---|---|---|
| 202 | Lệnh được nhận | Theo dõi trạng thái qua GET hoặc SignalR |
| 202 + header `Idempotent-Replayed: true` | Gửi lại cùng key, cùng nội dung | Đây là kết quả cũ, không có giao dịch mới |
| 400 | Thiếu key, `from` = `to`, số tiền ≤ 0, quá 2 chữ số thập phân | Sửa request |
| 409 | Request cùng key đang được xử lý | Đợi một chút rồi gửi lại cùng key |
| 422 | Cùng key nhưng nội dung khác | Dùng key mới cho lệnh mới |
| 503 | Redis không sẵn sàng | Gửi lại **cùng key** sau vài giây |

Quy tắc: **một lệnh chuyển = một key**. Khi retry vì lỗi mạng hoặc 503, luôn dùng lại key cũ.

### 5.3 Realtime (NotificationService, `http://localhost:5003`)

SignalR hub tại `/hubs/transfers`. Mỗi client nhận mọi cập nhật; có thể gọi `Subscribe(accountId)` /
`Unsubscribe(accountId)` để nhận riêng cập nhật của một tài khoản. Xem `web/src/useTransferHub.ts` làm ví dụ.

NotificationService chỉ đẩy event mới phát sinh sau khi nó khởi động; muốn xem trạng thái cũ thì gọi GET.

---

## 6. Theo dõi Kafka

**Kafka UI:** <http://localhost:8080>
- **Topics**: xem message theo partition, key, header (`eventType`, `x-retry-count`, `x-error`...).
- **Consumers**: xem consumer group, offset và lag. Mỗi cặp (service, topic) có một group,
  ví dụ `account-service.transfer-requested`.

**Bằng dòng lệnh:**

```bash
make topics
```

```bash
docker exec tm-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
```

```bash
docker exec tm-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group account-service.transfer-requested
```

**Các topic chính:**

| Topic | Key | Ý nghĩa |
|---|---|---|
| `transfer.requested` | fromAccountId | Lệnh chuyển mới |
| `account.debited` / `account.debit-failed` | transferId | Kết quả trừ tiền |
| `account.credit-requested` | toAccountId | Yêu cầu cộng tiền |
| `account.credited` / `account.credit-failed` | transferId | Kết quả cộng tiền |
| `account.refund-requested` / `account.refunded` | fromAccountId / transferId | Hoàn tiền |
| `transfer.completed` / `transfer.failed` | transferId | Kết quả cuối |

Mỗi topic được consume có thêm `<topic>.retry` và `<topic>.dlq`. Danh sách đầy đủ ở `scripts/create-topics.sh`.

**Xem log service:** log in ra terminal đang chạy service. Log hạ tầng:

```bash
make logs
```

---

## 7. Xử lý message lỗi: retry, DLQ và replay

Khi xử lý một message bị lỗi:
1. Consumer thử lại tại chỗ 3 lần.
2. Nếu vẫn lỗi, message được chép sang `<topic>.retry`, chờ 5 giây, rồi 30 giây, rồi 2 phút.
3. Hết 3 vòng vẫn lỗi thì vào `<topic>.dlq`.
4. Message hỏng (JSON sai, thiếu `eventId`) vào thẳng `.dlq`.

Trong lúc đó, các message khác trên cùng partition vẫn chạy bình thường.
Giao dịch tương ứng nằm yên ở trạng thái hiện tại (thường là `PENDING` hoặc `DEBITED`) cho đến khi được replay.

**Xem message trong DLQ:**

```bash
dotnet run --project tools/DlqReplay -- list transfer.requested.dlq
```

**Đưa message về topic gốc** sau khi đã sửa nguyên nhân:

```bash
dotnet run --project tools/DlqReplay -- replay transfer.requested.dlq --offset 0
```

```bash
dotnet run --project tools/DlqReplay -- replay transfer.requested.dlq --all
```

Replay an toàn khi chạy nhiều lần: consumer có inbox (`processed_messages`) nên message đã xử lý sẽ bị bỏ qua,
không trừ tiền hai lần.

---

## 8. Chạy test

```bash
dotnet test TransferMoney.slnx
```

Test tích hợp tự dựng Kafka, Postgres và Redis bằng Testcontainers, nên **Docker phải đang chạy**.
Không cần `make up`. Toàn bộ khoảng 192 test, mất khoảng 3 phút (phần lớn là `Reliability.Tests`).

Chạy riêng một nhóm:

```bash
dotnet test tests/Shared.Tests
```

Kiểm tra web build được:

```bash
cd web && npm run build
```

---

## 9. Chạy thí nghiệm

`scripts/experiments/` chứa script cho 7 thí nghiệm trong PLAN §10: rebalance, kill consumer, 100 giao dịch song song,
lost update, tắt Kafka, poison/retry/DLQ/replay, reset offset, consumer lag.

Chuẩn bị: `make up`, `dotnet build TransferMoney.slnx`, và **tắt các service đang chạy tay**
vì script tự khởi động service với cờ thí nghiệm riêng.

```bash
./scripts/experiments/run-all.sh
```

```bash
./scripts/experiments/03c-lost-update.sh
```

Mỗi script in `PASS`/`FAIL` cho từng kỳ vọng. Chạy lần lượt, không chạy song song. Chạy `06-reset-offsets.sh` sau cùng.

- Cách chạy và quan sát từng thí nghiệm: [scripts/experiments/README.md](../scripts/experiments/README.md)
- Kết quả đã ghi lại: [experiments.md](experiments.md)
- Bài học rút ra: [learning/06-thi-nghiem.md](learning/06-thi-nghiem.md)

---

## 10. Cấu hình

Mọi cấu hình nằm trong `appsettings.json` của từng service, ghi đè bằng biến môi trường
(dấu `:` thay bằng `__`).

| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| `ConnectionStrings__Postgres` | `Host=localhost;...;Username=postgres;Password=postgres` | Kết nối DB |
| `ConnectionStrings__Redis` | `localhost:6379` | Kết nối Redis |
| `Kafka__BootstrapServers` | `localhost:9092` | Địa chỉ Kafka |
| `Kafka__Retry__InPlaceAttempts` | `3` | Số lần thử lại tại chỗ |
| `Kafka__Retry__RetryDelays__0` / `__1` / `__2` | `00:00:05`, `00:00:30`, `00:02:00` | Thời gian chờ mỗi vòng retry |

Ví dụ rút ngắn vòng retry đầu tiên khi tự thử:

```bash
Kafka__Retry__RetryDelays__0=00:00:02 dotnet run --project src/AccountService
```

User/password Postgres của Docker đặt trong `.env` (xem `.env.example`). Nếu đổi, phải đặt
`ConnectionStrings__Postgres` cho từng service.

**Cờ thí nghiệm:** mặc định tắt hết, chỉ dùng khi học. Mỗi cờ bật sẽ in cảnh báo `EXPERIMENT FLAG ON` lúc khởi động.

| Service | Biến | Tác dụng |
|---|---|---|
| AccountService | `Experiments__UnsafeReadModifyWrite=true` (+ `Experiments__UnsafeDelayMs`) | Cập nhật số dư không an toàn, để thấy lost update |
| AccountService | `Experiments__ThrowInDebitForAccountId=<id>` | Trừ tiền từ tài khoản này luôn lỗi (retry rồi vào DLQ) |
| AccountService | `Experiments__FailCreditForAccountId=<id>` | Cộng tiền vào tài khoản này luôn lỗi |
| AccountService | `Experiments__ConsumerDelayMs=<ms>` | Làm chậm consumer, để thấy lag |
| TransferService | `Experiments__RandomTransferRequestedKey=true` | Key ngẫu nhiên cho `transfer.requested` |

**Chạy nhiều instance AccountService** (quan sát rebalance): build một lần, rồi mỗi instance một cổng.

```bash
dotnet run --project src/AccountService --no-build --no-launch-profile --urls http://localhost:5012
```

---

## 11. Dừng và dọn dẹp

Dừng service: `Ctrl+C` ở từng terminal. Dừng hạ tầng, giữ dữ liệu:

```bash
make down
```

Xoá sạch dữ liệu (DB, topic, Redis), quay về trạng thái ban đầu:

```bash
make reset
```

Sau `make reset`, chạy lại `make up` rồi khởi động service; tài khoản demo sẽ được tạo lại.

---

## 12. Xử lý sự cố

| Triệu chứng | Nguyên nhân thường gặp | Cách xử lý |
|---|---|---|
| `make up` báo lỗi cổng đã dùng | Cổng 9092/5432/6379/8080 đang bận | Tắt chương trình đang chiếm cổng |
| `create-topics.sh` báo Kafka chưa healthy | Kafka khởi động chậm | Chạy lại `make up` |
| Service log lỗi `Unknown topic` | Chưa tạo topic (topic không tự tạo) | `./scripts/create-topics.sh` |
| POST trả 503 | Redis chưa chạy hoặc service chưa kết nối xong Redis | Kiểm tra `docker ps`, đợi vài giây rồi gửi lại cùng key |
| Giao dịch đứng ở `PENDING` | AccountService chưa chạy, hoặc message nằm ở `.retry`/`.dlq` | Chạy AccountService; xem Kafka UI; dùng DLQ replay (mục 7) |
| Giao dịch đứng ở `DEBITED` | Bước cộng tiền đang retry hoặc đã vào DLQ | Xem `account.credit-requested.retry` / `.dlq` |
| Web không cập nhật realtime | NotificationService chưa chạy | Chạy service; web tự kết nối lại |
| Web báo lỗi gọi API | Một trong ba service chưa chạy | Kiểm tra `/health` từng service |
| `dotnet test` lỗi Docker | Docker daemon chưa chạy | Khởi động Docker rồi chạy lại |
| Muốn làm lại từ đầu | – | `make reset`, rồi `make up` |
