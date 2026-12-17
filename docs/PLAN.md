# Kế hoạch MVP – App chuyển tiền để học Apache Kafka

> Stack: .NET 10 (BE) · React + Vite (FE) · PostgreSQL · Redis · Apache Kafka — chạy toàn bộ ở local.

## 1. Mục tiêu học

App chỉ là cái cớ. Thứ cần học là các khái niệm Kafka sau, và mỗi khái niệm gắn với một tính năng cụ thể:

| Khái niệm Kafka | Gắn với phần nào trong app |
|---|---|
| Topic, partition, message key | Các event chuyển tiền, key = `accountId` |
| Thứ tự message trong một partition | Các lệnh trừ tiền của cùng một tài khoản được xử lý theo thứ tự gửi. Lưu ý: thứ tự chỉ có trong một partition của một topic; trừ/cộng/hoàn tiền nằm ở các topic khác nhau nên chống race phải làm ở DB (ADR 0002) |
| Consumer group, rebalance | Chạy 2–3 instance của Account Service cùng lúc |
| Offset, commit thủ công | Chỉ commit sau khi ghi DB thành công |
| At-least-once, idempotent consumer | Message bị giao trùng thì không trừ tiền hai lần |
| Transactional Outbox | Ghi DB và publish event mà không mất event |
| Saga (choreography), compensation | Trừ tiền xong nhưng cộng tiền lỗi thì hoàn tiền |
| Retry topic, Dead Letter Queue (DLQ) | Xử lý message lỗi (poison message) |
| Replay | Reset offset để dựng lại dữ liệu |

## 2. Kiến trúc

```
React (Vite)
   │  REST + SignalR
   ▼
Transfer Service (.NET) ──► Postgres: transfer_db
   │  outbox → Kafka
   ▼
┌──────────── Kafka (KRaft, 1 broker) ────────────┐
│ transfer.requested   account.credit-requested   │
│ account.debited      account.debit-failed       │
│ account.credited     account.credit-failed      │
│ account.refund-requested  account.refunded      │
│ transfer.completed/failed   *.retry  *.dlq      │
└─────────────────────────────────────────────────┘
   ▲               ▲
Account Service   Notification Service
(Postgres:        (SignalR push lên FE)
 account_db,
 Redis cache)
```

Có 3 service, mỗi service một database riêng (dùng chung một instance Postgres, tách thành nhiều DB). Cách tách này buộc các service phải giao tiếp với nhau qua Kafka.

## 3. Luồng chuyển tiền (saga)

1. **FE** gọi `POST /api/transfers { fromId, toId, amount }`, kèm header `Idempotency-Key`.
2. **Transfer Service**:
   - Kiểm tra idempotency key trong Redis. Nếu key đã tồn tại thì trả lại kết quả cũ.
   - Trong một transaction DB: insert `transfers` với trạng thái `PENDING`, đồng thời insert `outbox_messages` chứa event `TransferRequested` (key = `fromId`).
   - Trả về `202 Accepted` kèm `transferId`. API không gọi Kafka, nên Kafka tắt thì API vẫn nhận request (không còn nhánh 503 "publish failed").
3. **Outbox Publisher** (`OutboxPublisher<TDbContext>`, BackgroundService, có ở cả Transfer và Account Service) mỗi 500 ms (hoặc ngay khi app vừa ghi outbox) lấy tối đa 100 dòng `sent_at IS NULL` theo thứ tự `id` bằng `FOR UPDATE SKIP LOCKED`, publish lần lượt, đợi broker ack rồi set `sent_at`. Gửi lỗi thì dừng batch, tăng `attempts`, back-off. Đây là **at-least-once**: chết sau khi gửi nhưng trước khi đánh dấu thì event được gửi lại (cùng `eventId`). Chi tiết: ADR 0003.
   - Từ giai đoạn 3, **không code nào publish trực tiếp** trong request hay consumer: mọi event đi ra (ở các bước dưới, "publish" nghĩa là "ghi vào outbox trong cùng transaction").
4. **Account Service** consume `transfer.requested`, mỗi message một transaction theo thứ tự: insert `processed_messages` (`ON CONFLICT DO NOTHING`; 0 dòng = trùng → bỏ qua, commit offset) → `UPDATE` số dư + ledger → insert outbox → `COMMIT` → commit offset:
   - Đủ số dư thì trừ tiền và publish `account.debited`; không đủ thì publish `account.debit-failed`.
   - Sau khi trừ tiền, publish `CreditRequested` lên `account.credit-requested` (key = `toId`). Consumer của topic này cộng tiền cho `toId` rồi publish `account.credited`.
   - Nếu tài khoản đích không tồn tại hoặc bị khoá thì publish `account.credit-failed` (key = `transferId`) **và** `RefundRequested` lên `account.refund-requested` (key = `fromId`), cả hai trong cùng transaction. Bước compensation (`RefundRequestedConsumer`) consume topic này, hoàn tiền cho `fromId` **không kiểm tra status** (tiền phải về kể cả khi nguồn vừa bị khoá), ghi ledger `REFUND` rồi publish `account.refunded` (chép `reason`). Chi tiết: ADR 0004 mục 1.
   - **Lỗi khi xử lý message** (mọi consumer, ADR 0004): retry tại chỗ tối đa 3 lần → copy nguyên byte sang `<topic>.retry` và commit offset gốc → retry consumer thử lại sau 5 s, 30 s, 2 phút → hết 3 vòng thì sang `<topic>.dlq`. JSON hỏng / `eventType` lạ / `PoisonMessageException` vào thẳng `.dlq`. Message lỗi không được ghi inbox (transaction rollback) nên xử lý lại được; retry consumer ghi inbox bằng group của consumer chính.
5. **Transfer Service** consume các event kết quả (cũng qua `processed_messages`), cập nhật trạng thái và ghi event cuối vào outbox trong cùng transaction:
   - `account.debited` → `DEBITED`.
   - `account.credited` → `COMPLETED`, publish `transfer.completed`.
   - `account.debit-failed` → `FAILED`, publish `transfer.failed`.
   - `account.credit-failed` → `REFUNDING` (đang hoàn tiền); `account.refunded` → `FAILED`, publish `transfer.failed`.
   - Các event này nằm trên các topic khác nhau nên có thể tới lệch thứ tự; `COMPLETED` và `FAILED` là trạng thái cuối, event tới muộn là no-op nhưng vẫn commit offset. Bảng chuyển trạng thái đầy đủ: ADR 0001 mục 6.
6. **Notification Service** consume event cuối và gửi thông báo qua SignalR để FE cập nhật realtime. Notification **không** đụng tới Redis: cache số dư do Account Service tự xoá (mục 6).

## 4. Thiết kế topic

| Topic | Partitions | Key | Producer → Consumer |
|---|---|---|---|
| `transfer.requested` | 3 | fromAccountId | Transfer → Account |
| `account.credit-requested` | 3 | toAccountId | Account → Account |
| `account.refund-requested` | 3 | fromAccountId | Account → Account (compensation) |
| `account.debited`, `account.credited`, `account.debit-failed`, `account.credit-failed`, `account.refunded` | 3 | transferId | Account → Transfer |
| `transfer.completed`, `transfer.failed` | 3 | transferId | Transfer → Notification |
| `<topic>.retry`, `<topic>.dlq` cho **mỗi** topic được consume (10 topic trên, trừ `demo.hello` → 20 topic) | 1 | giữ key gốc | Consumer của topic gốc → retry consumer cùng service / DLQ (thủ công, replay) |
| `demo.hello` | 3 | tuỳ chọn (có/không key) | Demo console giai đoạn 1 |

Payload là JSON và luôn có: `eventId` (GUID, dùng để chống trùng), `eventType`, `occurredAt`, `correlationId` (= transferId). Message thiếu một trong các trường này (hoặc `eventId`/`correlationId` rỗng) bị coi là poison message và đi vào DLQ.

Mỗi topic domain chỉ chứa **một** loại event; topic retry/DLQ chứa bản sao nguyên byte của message gốc (giữ key và header gốc, thêm `x-original-topic/partition/offset`, `x-consumer-group`, `x-retry-count`, `x-retry-not-before`, `x-error`, `x-error-type`). Tên lấy bằng `Topics.RetryOf(topic)` / `Topics.DlqOf(topic)`; quy ước và đánh đổi (mất thứ tự theo key cho message đi qua retry): `docs/adr/0004-retry-and-dlq.md`. Tên topic, partition, key và ánh xạ `eventType` nằm trong `src/Shared/Contracts/` (`Topics`, `EventTypes`). Chi tiết lý do: `docs/adr/0001-event-contracts.md`. Key chỉ cho thứ tự trong một partition của một topic, không chống được race giữa các topic: xem `docs/adr/0002-balance-concurrency.md`.

## 5. Database (Postgres)

**account_db**
- `accounts(id, owner_name, balance numeric(18,2), status, version, updated_at)`
- `ledger_entries(id, account_id, transfer_id, amount, type DEBIT/CREDIT/REFUND, created_at)` — sổ cái, chỉ insert, không update. Unique index `(transfer_id, type)`: mỗi transfer tối đa một dòng mỗi loại.
- Ràng buộc `CHECK (balance >= 0)` trên `accounts`.
- Mọi thay đổi số dư là một câu `UPDATE` có điều kiện (ví dụ `SET balance = balance - @a ... WHERE id = @id AND balance >= @a`), không đọc-rồi-ghi trong C#. Chi tiết: `docs/adr/0002-balance-concurrency.md`.
- `processed_messages(event_id uuid, consumer_group text, processed_at, PK(event_id, consumer_group))` — inbox chống xử lý trùng; ghi trong cùng transaction với thay đổi nghiệp vụ. Không xoá ở MVP (ADR 0003, vấn đề mở 5).
- `outbox_messages(id bigserial PK, event_id uuid UNIQUE, topic text, message_key text, event_type text, payload bytea, created_at, sent_at NULL, attempts int, last_error text NULL)` + partial index trên `id WHERE sent_at IS NULL`. `payload` là đúng byte do `EventSerializer` tạo ra (xem bằng `convert_from(payload, 'UTF8')`). Dòng đã gửi bị relay xoá sau 7 ngày. Chi tiết: `docs/adr/0003-outbox-and-idempotent-consumers.md`.

**transfer_db**
- `transfers(id, from_id, to_id, amount, status, failure_reason, created_at, updated_at)` — `status`: `PENDING`, `DEBITED`, `REFUNDING`, `COMPLETED`, `FAILED`.
- `outbox_messages`, `processed_messages` — giống account_db.

## 6. Redis dùng vào việc gì

- **Idempotency key** của API: `idem:transfer:{key}`, `SET NX` claim, TTL 24h cho cả `in-progress` và `completed`; thiếu header → 400, trùng → replay 202 (`Idempotent-Replayed: true`) / 409 / 422; Redis chết → 503 (fail closed). Chỉ là front guard best-effort, cột unique trong DB là vấn đề mở (ADR 0005).
- **Cache số dư** khi đọc `GET /accounts/{id}` (cache-aside). Account Service tự xoá key cache của tài khoản ngay sau khi commit transaction thay đổi số dư (trừ, cộng, hoàn tiền). Không service nào khác ghi hay xoá cache này. TTL 60s, header `X-Cache`, cache không bao giờ dùng để quyết định tiền, lỗi Redis không làm hỏng request (ADR 0005).
- (Tuỳ chọn) **Rate limit** số lần chuyển tiền trên mỗi tài khoản mỗi phút.

## 7. Tech stack

**Backend (.NET 10)**
- `Confluent.Kafka` — dùng client gốc. Chưa dùng MassTransit/Wolverine ở giai đoạn đầu vì chúng che mất các khái niệm cần học.
- EF Core + `Npgsql`
- `StackExchange.Redis`
- ASP.NET Core SignalR
- Serilog (OpenTelemetry thêm sau)

**Frontend**: React + Vite + TypeScript, `@microsoft/signalr`. Chỉ cần 3 màn hình:
1. Danh sách tài khoản và số dư
2. Form chuyển tiền
3. Lịch sử giao dịch, cập nhật trạng thái realtime

**Hạ tầng local (`docker-compose.yml`)**
- `apache/kafka` (KRaft, 1 broker, không cần Zookeeper)
- `kafbat/kafka-ui` — xem topic, partition, offset, consumer lag
- `postgres:17`
- `redis:7`
- (Tuỳ chọn) `pgadmin`

Các service .NET và FE chạy trực tiếp bằng `dotnet run` / `npm run dev` cho dễ debug; chỉ hạ tầng chạy trong Docker.

## 8. Cấu trúc thư mục

```
transfer-money/
├── docker-compose.yml
├── src/
│   ├── Shared/                 # Event contracts, Kafka helpers, Outbox base
│   ├── TransferService/        # API + Outbox publisher + result consumer
│   ├── AccountService/         # API đọc số dư + consumers
│   └── NotificationService/    # Consumer + SignalR hub
├── web/                        # React app (Vite, SignalR client)
├── tools/
│   └── DlqReplay/              # Công cụ replay DLQ
└── docs/
    ├── PLAN.md                 # File này
    ├── adr/                    # Architecture Decision Records
    └── experiments.md          # Ghi chép kết quả các thí nghiệm
```

## 9. Lộ trình theo giai đoạn

| Giai đoạn | Việc cần làm | Học được |
|---|---|---|
| **0. Hạ tầng** (0.5 ngày) | docker-compose, script tạo topic, mở Kafka UI | Broker, topic, partition |
| **1. Hello Kafka** (1 ngày) | Console producer/consumer bằng .NET, gửi có key và không có key | Partitioning, consumer group, offset |
| **2. Happy path** (2–3 ngày) | Transfer API → Kafka → Account trừ/cộng tiền → cập nhật trạng thái (chưa outbox) | Event-driven flow, serialize event |
| **3. Độ tin cậy** (2–3 ngày) | Bảng `outbox_messages` + `OutboxPublisher` (SKIP LOCKED, at-least-once) ở Transfer và Account Service; bỏ mọi publish trực tiếp và nhánh 503 của API; inbox `processed_messages` trong mọi consumer (insert trước, rồi nghiệp vụ, rồi outbox, commit DB rồi mới commit offset); giữ `EnableIdempotence=true`, `Acks=All`. Thiết kế: ADR 0003 | At-least-once, exactly-once "về mặt hiệu ứng", vì sao producer idempotent không thay được inbox |
| **4. Saga & lỗi** (2 ngày) | Credit-failed → `AccountCreditFailed` + `RefundRequested`; `RefundRequestedConsumer` (ledger `REFUND`, `AccountRefunded`); `KafkaConsumerWorker`: retry tại chỗ 3 lần → `<topic>.retry` (5 s / 30 s / 2 phút, pause partition chờ `x-retry-not-before`) → `<topic>.dlq`; poison thẳng DLQ; retry consumer cho mọi topic được consume; công cụ replay DLQ. Thiết kế: ADR 0004 | Compensation, poison message, retry topic vs retry chặn, đánh đổi thứ tự |
| **5. Redis + FE** (2 ngày) | Idempotency key (Redis, fail closed), cache số dư (evict sau commit), Notification Service + SignalR (`AutoOffsetReset.Latest`, không inbox), UI React (không hạ cấp trạng thái). Thiết kế: ADR 0005 | Tích hợp end-to-end |
| **6. Thí nghiệm** (tuỳ ý) | Script `scripts/experiments/` cho cả 7 thí nghiệm mục 10, cờ thí nghiệm `Experiments__*` trong service; kết quả thật ở `docs/experiments.md` | Hiểu sâu cách Kafka vận hành |

**Trạng thái:** giai đoạn 0–6 đã xong (mọi thí nghiệm mục 10 khớp kỳ vọng, không phát hiện lỗi production). MVP hoàn tất.

**Giới hạn đã biết / việc tiếp theo:**
- Outbox publisher chỉ ghi `attempts`/`last_error` khi `ProduceAsync` ném lỗi, tức sau delivery timeout của producer (`MessageTimeoutMs = 15 s`); trong khoảng đó dòng vẫn bị khoá trong transaction và hiện `attempts = 0`, `last_error` rỗng (thấy ở 10.4). Không ảnh hưởng tính đúng, chỉ làm việc giám sát outbox chậm hơn.
- Idempotency key mới nằm ở Redis (best-effort); chưa có cột unique `transfers.idempotency_key` trong Postgres (ADR 0005, câu hỏi mở 1).
- Notification Service chạy nhiều instance cần backplane (Redis hoặc Azure SignalR) cho group SignalR (ADR 0005, câu hỏi mở 2).
- Migration lúc khởi động đã được tuần tự hoá bằng Postgres advisory lock (`src/Shared/Data/StartupMigrations.cs`), nên nhiều instance bật cùng lúc trên database mới không chạy migration hai lần.

## 10. Các thí nghiệm nên làm

Mỗi thí nghiệm có script `scripts/experiments/NN-*.sh` (cách chạy: `scripts/experiments/README.md`, chạy tất cả: `run-all.sh`) và kết quả thật ở `docs/experiments.md` (cùng số mục). Chạy lần lượt, không song song.

Cờ thí nghiệm (biến môi trường của tiến trình service, mặc định tắt, chỉ dùng cho thí nghiệm, bật thì log Warning lúc khởi động):
- Account Service: `Experiments__UnsafeReadModifyWrite` + `Experiments__UnsafeDelayMs` (mặc định 20 ms; 10.3C), `Experiments__ThrowInDebitForAccountId` (10.5c), `Experiments__ConsumerDelayMs` (10.2, 10.5b, 10.5e, 10.7), `Experiments__FailCreditForAccountId` (mọi credit tới tài khoản này ném lỗi → retry → DLQ).
- Transfer Service: `Experiments__RandomTransferRequestedKey` (10.3A).

1. **Chạy 3 instance Account Service** để quan sát rebalance; chạy 4 instance trên 3 partition để thấy một instance nằm không. (`01-rebalance.sh`)
2. **Kill consumer giữa chừng** (trước khi commit offset) → kiểm tra có bị trừ tiền hai lần không. Kỳ vọng: không, nhờ `processed_messages`. (`02-kill-consumer.sh`)
3. **Bắn 100 giao dịch song song từ cùng một tài khoản** → số dư cuối phải đúng, không âm, và tổng ledger khớp số dư. Thứ tự trừ tiền đi theo key = accountId; tính đúng của số dư là nhờ `UPDATE` có điều kiện ở DB (ADR 0002). (`03-parallel-base.sh`)
   - Biến thể A: đổi key thành random → các lệnh trừ rải ra 3 partition, thứ tự trừ thay đổi (lệnh nào bị từ chối vì hết tiền sẽ khác) nhưng số dư vẫn đúng. (`03a-random-key.sh`)
   - Biến thể B: **trộn trừ và cộng trên cùng một tài khoản** (ví dụ A→B, B→A, C→A chạy đồng thời) → trừ và cộng của A nằm ở 2 topic khác nhau nên chạy song song dù key đều là A. Số dư vẫn phải đúng. (`03b-mixed.sh`)
   - Biến thể C (để thấy lỗi): tạm thay `UPDATE` có điều kiện bằng đọc-rồi-ghi trong C# (cờ chỉ dùng cho thí nghiệm) và chạy lại biến thể B → thấy lost update: tổng ledger không khớp số dư. (`03c-lost-update.sh`)
4. **Tắt Kafka trong lúc gọi API** → API vẫn nhận request nhờ outbox; event được gửi khi Kafka hoạt động lại. (`04-kafka-down.sh`)
5. **Message lỗi: poison, retry, DLQ** (ADR 0004).
   - Gửi một message JSON hỏng (hoặc thiếu `eventId`) lên `transfer.requested` → vào thẳng `transfer.requested.dlq` (`x-retry-count = 0`), partition gốc chạy tiếp ngay. `x-error-type`: JSON cú pháp sai cho `System.Text.Json.JsonReaderException` (lớp con của `JsonException`), thiếu `eventId` cho `System.Text.Json.JsonException`. (`05a-poison.sh`)
   - Lỗi tạm thời: tắt Postgres vài giây khi đang chuyển tiền → message sang `transfer.requested.retry`, bật lại → vòng retry xử lý thành công, số dư đúng, không trừ hai lần. (`05b-transient-postgres.sh`)
   - Lỗi vĩnh viễn (cờ thí nghiệm làm handler luôn ném) → thấy message đi qua 3 vòng (`x-retry-count` 1→2→3, cách nhau ~5 s, 30 s, 2 phút) rồi vào `.dlq`. Trong lúc đó các transfer khác cùng partition vẫn chạy (khác giai đoạn 3: retry chặn cả consumer). (`05c-permanent-failure.sh`)
   - Replay: tắt cờ, chạy công cụ replay DLQ → message quay về topic gốc và được xử lý; replay lần hai bị inbox bỏ qua. (`05d-replay.sh`)
   - Compensation: chuyển tiền tới tài khoản `LOCKED` → `DEBITED` → `REFUNDING` → `FAILED`, số dư nguồn trở lại như cũ, ledger có `DEBIT` + `REFUND`. (`05e-compensation.sh`)
6. **Reset offset** consumer group về đầu (`kafka-consumer-groups --reset-offsets`) để thấy replay; idempotency phải chặn được message trùng. (`06-reset-offsets.sh`) Nên chạy **sau cùng**: `--to-earliest` replay cả các message poison của 05a nên chúng vào DLQ thêm một lần (`run-all.sh` đã chạy 06 sau 07).
7. **Theo dõi consumer lag** trên Kafka UI khi thêm delay vào consumer (`Experiments__ConsumerDelayMs`). (`07-consumer-lag.sh`; môi trường không có giao diện thì dùng `kafka-consumer-groups --describe`)

## 11. Ngoài phạm vi MVP

Authentication, Schema Registry (Avro/Protobuf), Kafka Streams/ksqlDB, cluster nhiều broker, Kubernetes, giao dịch đa tiền tệ.

---

Ước tính: khoảng 2–3 tuần nếu làm buổi tối.
