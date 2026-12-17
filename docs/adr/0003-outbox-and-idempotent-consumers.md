# ADR 0003 – Transactional Outbox và Idempotent Consumer (inbox)

- Trạng thái: Đã chấp nhận (giai đoạn 3)
- Ngày: 2026-12-17
- Liên quan: ADR 0001 (mục 4, 6), ADR 0002 (mục 3), `docs/PLAN.md` mục 3, 5, 9

## Bối cảnh

Ở giai đoạn 2, mọi chỗ gửi event đều làm **hai lần ghi tách rời** (dual write): commit transaction DB, rồi mới `ProduceAsync` lên Kafka.

| Nơi | Ghi DB | Rồi publish | Nếu chết / Kafka lỗi ở giữa |
|---|---|---|---|
| `POST /api/transfers` | insert `transfers` (`PENDING`) | `TransferRequested` | Transfer kẹt `PENDING` mãi (hiện tại: đánh dấu `FAILED` "publish failed" + trả 503, nhưng message có thể đã tới broker) |
| `TransferRequestedConsumer` | trừ tiền + ledger `DEBIT` | `AccountDebited`, `CreditRequested` | Tiền đã bị trừ nhưng không bao giờ được cộng cho bên nhận |
| `CreditRequestedConsumer` | cộng tiền + ledger `CREDIT` | `AccountCredited` | Transfer kẹt `DEBITED` |
| `TransferEventHandler` | đổi trạng thái | `TransferCompleted` / `TransferFailed` | Notification không bao giờ biết |

Tệ hơn: khi message được giao lại, nhánh "trùng" (unique violation trên ledger) không publish gì, nên event bị mất **vĩnh viễn**.

Mặt khác, consumer đã là **at-least-once** (commit offset sau khi xử lý, ADR 0001, `KafkaConsumerWorker`): chết sau khi commit DB nhưng trước khi commit offset thì message được đọc lại. Hiện tại chỉ có unique index ledger chặn trừ tiền hai lần, và chỉ ở Account Service.

## Quyết định

### 1. Transactional outbox, mỗi service một bảng trong DB của nó

Bảng `outbox_messages` có ở cả `transfer_db` và `account_db`:

```sql
CREATE TABLE outbox_messages (
    id           bigserial    PRIMARY KEY,   -- thứ tự gửi
    event_id     uuid         NOT NULL UNIQUE, -- = IntegrationEvent.EventId, không đổi khi gửi lại
    topic        text         NOT NULL,      -- EventTypes.TopicOf(evt)
    message_key  text         NOT NULL,      -- key Kafka theo bảng ADR 0001 mục 3
    event_type   text         NOT NULL,      -- đi vào header eventType
    payload      bytea        NOT NULL,      -- đúng các byte EventSerializer.Serialize(evt)
    created_at   timestamptz  NOT NULL,
    sent_at      timestamptz  NULL,          -- NULL = chưa gửi
    attempts     int          NOT NULL DEFAULT 0,
    last_error   text         NULL
);
CREATE INDEX ix_outbox_messages_unsent ON outbox_messages (id) WHERE sent_at IS NULL;
```

- **Thay đổi nghiệp vụ + insert outbox nằm trong MỘT transaction DB.** Hoặc cả hai cùng có, hoặc không có gì: không còn trường hợp "đã trừ tiền nhưng không có event".
- Code xử lý request và consumer **không bao giờ publish trực tiếp nữa**. Chỉ outbox relay (mục 2) nói chuyện với Kafka để gửi event domain. (Ngoại lệ sau này: copy nguyên byte sang retry/DLQ ở giai đoạn 4 không phải event mới, nên không cần outbox.)
- `payload` là `bytea` chứa đúng byte sẽ gửi đi: relay không cần biết CLR type, không serialize lại, nên byte gửi lần 1 và lần gửi lại giống hệt nhau. Đọc bằng mắt trong psql: `SELECT convert_from(payload, 'UTF8') FROM outbox_messages;`.
- `event_id UNIQUE`: lỡ code insert cùng một event hai lần thì DB từ chối.

### 2. Outbox relay: `OutboxPublisher<TDbContext>`

Một `BackgroundService` cho mỗi service có DB (Transfer, Account). Vòng lặp:

1. Chờ tối đa **500 ms**, hoặc thức dậy sớm khi app vừa ghi outbox (tín hiệu trong process, ví dụ `Channel`/`SemaphoreSlim` dung lượng 1). Tín hiệu phải bắn **sau khi commit**; bắn sớm hơn cũng không sai, chỉ là relay chưa thấy dòng mới và phải chờ vòng sau.
2. Trong một transaction:
   ```sql
   SELECT * FROM outbox_messages
   WHERE sent_at IS NULL
   ORDER BY id
   LIMIT 100
   FOR UPDATE SKIP LOCKED;
   ```
3. Gửi **lần lượt theo `id`**, `await` từng `ProduceAsync` (đợi broker ack với `Acks=All`). Key = `message_key`, header `eventType` = `event_type`.
4. Gửi được dòng nào thì set `sent_at = now()` cho dòng đó.
5. Gửi lỗi ở một dòng: **dừng batch** (không gửi tiếp các dòng sau, để giữ thứ tự), tăng `attempts`, ghi `last_error` cho dòng đó, **commit** transaction (để giữ `sent_at` của các dòng đã gửi trước nó), rồi back-off (ví dụ 1 s → 2 s → 5 s, tối đa vài chục giây) trước vòng sau.
6. Dọn dẹp: định kỳ (ví dụ mỗi giờ) xoá các dòng có `sent_at < now() - interval '7 days'`, trong transaction riêng.

Đảm bảo:

- **At-least-once khi publish.** Relay chết sau khi broker đã ack nhưng trước khi commit `sent_at` → transaction rollback → lần sau gửi lại. Cùng `event_id`, cùng byte. Vì vậy **mọi consumer phải idempotent** (mục 3).
- **Không mất dòng nào** vì điều kiện là `sent_at IS NULL`, không phải "id lớn hơn id đã gửi gần nhất". (Dùng mốc id sẽ làm **mất event**: sequence cấp id lúc insert, không phải lúc commit, nên một transaction cấp id nhỏ hơn có thể commit sau.)
- **Nhiều instance an toàn**: `FOR UPDATE SKIP LOCKED` làm hai relay không bao giờ lấy cùng một dòng cùng lúc.
- **Kafka tắt thì API vẫn chạy** (thí nghiệm 4): dòng nằm chờ trong outbox, tới khi Kafka lên lại thì được gửi.

### 3. Idempotent consumer ("inbox"): `processed_messages`

```sql
CREATE TABLE processed_messages (
    event_id        uuid         NOT NULL,
    consumer_group  text         NOT NULL,   -- ví dụ account-service.transfer-requested
    processed_at    timestamptz  NOT NULL,
    PRIMARY KEY (event_id, consumer_group)
);
```

Có ở cả `account_db` và `transfer_db`. Thứ tự **bắt buộc** trong transaction của handler:

```
BEGIN
  1. INSERT INTO processed_messages (event_id, consumer_group, processed_at)
     VALUES (@eventId, @group, now()) ON CONFLICT DO NOTHING;
     -- 0 dòng => message trùng: không làm gì thêm, kết thúc tx, commit offset, bỏ qua.
  2. Các UPDATE nghiệp vụ (UPDATE có điều kiện, ADR 0002) + ledger.
  3. INSERT các dòng outbox_messages cho event đi ra.
COMMIT
-- sau đó KafkaConsumerWorker mới commit offset.
```

- **Insert inbox đầu tiên** là có chủ ý: nếu hai consumer cùng xử lý một message (consumer "zombie" lúc rebalance), transaction thứ hai bị chặn ở `INSERT` tới khi transaction đầu commit, rồi nhận `ON CONFLICT` → 0 dòng → bỏ qua. Nó không bao giờ chạy tới bước trừ tiền.
- **Mọi nhánh đều ghi inbox và commit**, kể cả nhánh thất bại nghiệp vụ và no-op: không đủ tiền → inbox + outbox `AccountDebitFailed`; message không hợp lệ → inbox + outbox `AccountDebitFailed (invalid-request)`; event tới muộn ở Transfer Service → inbox, không outbox (ADR 0001 mục 6). Không còn `RollbackAsync()` rồi publish ở ngoài transaction.
- Lỗi tạm thời (DB rớt, `DbUpdateConcurrencyException`...) → rollback **toàn bộ**, kể cả dòng inbox → worker retry message. Không được commit inbox khi phần nghiệp vụ chưa xong.
- **Lớp bảo vệ thứ hai vẫn giữ**: unique `ledger_entries(transfer_id, type)` (ADR 0002 mục 3). Nếu nó vẫn bị vi phạm (cùng lệnh nhưng `eventId` khác), Postgres đã huỷ transaction: rollback toàn bộ, log Warning, commit offset. Không publish gì: lần xử lý đầu đã ghi outbox rồi, nên lần này "trùng" thật sự nghĩa là "đã gửi".
- `consumer_group` nằm trong khoá để hai group khác nhau đọc cùng một event (ví dụ sau này thêm consumer thống kê) mỗi group vẫn xử lý một lần.

**Crash giữa commit DB và commit offset** → message được giao lại → inbox báo trùng → bỏ qua, commit offset. Đây là **"exactly-once về mặt hiệu ứng"** (exactly-once effect) dựng trên giao nhận at-least-once: message có thể tới nhiều lần, nhưng thay đổi số dư và event đi ra chỉ xảy ra một lần, vì cả hai nằm chung một transaction với dòng inbox.

### 4. Producer vẫn idempotent, nhưng đó là chuyện khác

`EnableIdempotence = true` + `Acks = All` (giữ nguyên, `KafkaConfigFactory`). Producer idempotent đánh số (producer id + sequence) cho từng message trên từng partition, nên broker loại được bản trùng sinh ra do **client tự retry trong cùng một phiên producer** (ví dụ ack bị mất, librdkafka gửi lại). Nó **không** chống được:

- relay chết rồi khởi động lại → producer id mới → broker coi lần gửi lại là message mới;
- relay `ProduceAsync` báo timeout nhưng thực ra message đã vào broker → lần sau gửi lại;
- hai lần insert outbox của hai lần xử lý (đã chặn bằng inbox).

Vì vậy trùng lặp ở mức ứng dụng là chuyện **bình thường** và inbox là thứ xử lý nó. (Kafka transactions / `IsolationLevel.ReadCommitted` chỉ giúp exactly-once khi cả đầu vào lẫn đầu ra đều là Kafka; ở đây trạng thái nằm trong Postgres nên không dùng, ngoài phạm vi.)

### 5. Transfer Service API

`POST /api/transfers`: trong một transaction insert `transfers` (`PENDING`) + `outbox_messages` (`TransferRequested`, key = `fromAccountId`), commit, bắn tín hiệu cho relay, trả `202 Accepted`. Nhánh `503 "publish failed"` và việc đánh dấu `FAILED` khi Kafka lỗi **bị bỏ**: API không còn phụ thuộc Kafka. DB lỗi thì trả 500 như mọi lỗi khác.

## Hệ quả

- Migration mới cho cả hai DB: `outbox_messages` (+ partial index) và `processed_messages`.
- Shared có thêm `OutboxPublisher<TDbContext>` và một helper ghi outbox (tạo dòng từ `IntegrationEvent` + key). `IEventPublisher` chỉ còn được relay dùng (hoặc relay dùng `IProducer` trực tiếp).
- Các `CancellationToken.None` quanh publish trong consumer (để "không bỏ dở publish sau khi đã commit") không cần nữa: sau commit DB chỉ còn commit offset, và mất offset thì inbox lo.
- Độ trễ end-to-end tăng thêm một bước relay (thường vài ms nhờ tín hiệu, tối đa ~500 ms ở instance khác).
- Thí nghiệm 2, 4, 6 (PLAN mục 10) giờ có kỳ vọng rõ: không trừ hai lần, API sống khi Kafka tắt, replay bị inbox chặn.
- Hai bảng mới quan sát được trực tiếp: `SELECT id, topic, attempts, last_error FROM outbox_messages WHERE sent_at IS NULL;` để thấy event đang kẹt.

## Vấn đề mở (Open issues)

1. **Thứ tự có thể đảo, kể cả với MỘT relay.** `ORDER BY id` không phải thứ tự commit: sequence cấp id lúc insert. Transaction A lấy id 10, transaction B lấy id 11, B commit trước → relay gửi 11, vòng sau mới gửi 10. Với **hai relay** thì thêm một nguồn đảo: relay 1 khoá 1–100, relay 2 lấy 101–200 cùng lúc, hai dòng cùng key ở hai batch được gửi theo thứ tự bất kỳ.
   - *Có chấp nhận được không?* **Có, với saga hiện tại.** Các dòng sinh ra trong cùng một transaction (ví dụ `AccountDebited` + `CreditRequested`) luôn nằm cùng batch và theo đúng thứ tự id. Hai dòng cùng key nhưng khác transaction là hai transfer **đồng thời**, vốn không có thứ tự định nghĩa (hai request API cùng lúc). Các event kết quả key = `transferId` mỗi topic chỉ có một event cho một transfer. Tính đúng của số dư dựa vào DB (ADR 0002), không dựa vào thứ tự.
   - *Giảm thiểu nếu cần:* chỉ cho **một relay hoạt động** mỗi DB bằng `pg_try_advisory_lock(<hằng số theo service>)` ở đầu mỗi vòng (instance không lấy được lock thì ngủ). `SKIP LOCKED` vẫn giữ làm lưới an toàn. Cách này loại nguồn đảo do hai relay, nhưng **không** loại được nguồn đảo do thứ tự commit; muốn chặt tuyệt đối theo key thì phải tuần tự hoá ghi theo key, ngoài phạm vi MVP. Đề xuất: MVP dùng SKIP LOCKED như thiết kế, ghi rõ giới hạn; advisory lock là việc tuỳ chọn / thí nghiệm.
2. **Head-of-line blocking do một dòng "độc".** Batch dừng ở dòng lỗi đầu tiên và luôn bắt đầu lại từ id nhỏ nhất, nên một dòng **không bao giờ** gửi được (`MsgSizeTooLarge`, topic không tồn tại khi tắt auto-create, payload hỏng) sẽ chặn **toàn bộ** outbox của service đó mãi mãi, không riêng key của nó. Đề xuất cho MVP: phân biệt lỗi tạm thời (broker không tới được, timeout → retry vô hạn) với lỗi vĩnh viễn; khi `attempts` vượt ngưỡng (ví dụ 10) thì log mức Critical với `id`/`event_id` để người vận hành xử lý tay. Không tự bỏ qua dòng (sẽ vỡ thứ tự và mất event). Có thể xem lại ở giai đoạn 4 cùng với DLQ.
3. **Transaction của relay mở trong lúc gọi mạng.** Các dòng bị `FOR UPDATE` trong suốt thời gian gửi batch; Kafka chậm thì transaction mở tối đa `MessageTimeoutMs` (15 s) cho dòng lỗi (cộng thời gian các dòng đã gửi trước nó). Ở local chấp nhận được (không chặn insert của app, chỉ giữ khoá dòng và trì hoãn vacuum). Cách khác nếu muốn tránh: cột "lease" (`locked_until`) thay cho khoá dòng; không làm ở MVP.
4. **Gửi tuần tự = một round-trip mỗi dòng.** `await` từng `ProduceAsync` dễ hiểu và giữ thứ tự, nhưng thông lượng chỉ vài trăm message/giây. Producer idempotent đã giữ thứ tự theo partition khi có nhiều request đang bay, nên có thể `Produce` cả batch rồi `Flush`/đợi hết delivery report; khi đó lỗi giữa batch khiến các dòng sau có thể đã được gửi (vẫn đúng vì at-least-once). Giữ cách tuần tự cho bài học; thí nghiệm 3 (100 giao dịch) vẫn đủ nhanh.
5. **Thời gian giữ `processed_messages`.** Thiết kế chưa nói khi nào xoá. Nếu xoá sớm hơn retention của topic (mặc định Kafka 7 ngày, repo không đổi), một lần replay (thí nghiệm 6) sẽ xử lý lại các event cũ; ledger unique chặn được trừ/cộng tiền hai lần ở Account Service, nhưng Transfer Service không có lớp thứ hai (chỉ có điều kiện `status IN (...)`, vẫn đủ vì trạng thái cuối là hấp thụ). Đề xuất: MVP **không xoá** `processed_messages`; nếu xoá thì phải giữ lâu hơn retention của mọi topic được consume.
6. **Đổi tên consumer group làm mất chống trùng.** `consumer_group` nằm trong khoá inbox, nên đổi tên group (`ConsumerGroupNames`) = mọi event cũ trông như mới; cùng với `AutoOffsetReset = Earliest`, group mới đọc lại toàn bộ topic. Chỉ ledger unique cứu Account Service. Ghi chú: không đổi tên group khi đã có dữ liệu, hoặc coi đó là một lần replay có chủ ý.
7. **Tín hiệu đánh thức chỉ có trong một process.** Dòng outbox do instance A ghi chỉ được instance A gửi ngay; instance B (nếu thắng SKIP LOCKED trước) phải đợi vòng 500 ms. Không sai, chỉ là độ trễ. Muốn đánh thức chéo instance thì dùng `LISTEN/NOTIFY` của Postgres; ngoài phạm vi.
8. **Notification Service không có DB** nên không có inbox: event cuối bị giao lại thì FE có thể nhận thông báo SignalR hai lần. Chấp nhận được (FE cập nhật theo `transferId`, hiển thị trạng thái mới nhất là idempotent tự nhiên).
