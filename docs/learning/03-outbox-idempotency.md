# Bài 03 – Độ tin cậy: Transactional Outbox và Idempotent Consumer (Phase 3)

Bài này vá chính xác các lỗ hổng dual-write ở mục 2.7 của [bài 02](02-happy-path-saga.md). Nên đọc lại mục đó trước.

> **Cập nhật sau phase 4:** các lớp đã đổi tên và tách ra. `TransferRequestedConsumer` → `TransferRequestedHandler`, `CreditRequestedConsumer` → `CreditRequestedHandler` (cùng thư mục `src/AccountService/Consumers/`, cùng triển khai `IKafkaHandler<TEvent>`). Vòng lặp consume nay nằm ở `KafkaWorkerBase<TEvent>`; `KafkaConsumerWorker<TEvent>` chỉ còn chính sách lỗi của topic gốc, cộng thêm `KafkaRetryWorker<TEvent>` cho topic `.retry` (xem [bài 04](04-saga-compensation-retry-dlq.md)). `GetRetryDelay` đã bị xoá (thay bằng `KafkaRetryOptions.GetInPlaceDelay`). **Mọi chỗ trỏ `TransferRequestedConsumer.cs:N`, `CreditRequestedConsumer.cs:N`, `KafkaConsumerWorker.cs:N` trong bài này là số dòng của code phase 3 (commit `df7918e`)**: xem bằng `git show df7918e:src/AccountService/Consumers/TransferRequestedConsumer.cs` hoặc `git show df7918e:src/Shared/Kafka/KafkaConsumerWorker.cs`. Tên lớp không kèm số dòng đã được sửa theo code hiện tại.

## 1. Đã làm gì

- **Bảng `outbox_messages`** ở cả `transfer_db` và `account_db`. Code nghiệp vụ không còn gọi Kafka nữa: nó `INSERT` event vào bảng này **trong cùng transaction** với thay đổi nghiệp vụ (`IOutbox.Add`, `src/Shared/Outbox/IOutbox.cs`).
- **`OutboxPublisher<TDbContext>`** (`src/Shared/Outbox/OutboxPublisher.cs`): một `BackgroundService` mỗi service, đọc các dòng chưa gửi, gửi lên Kafka, đánh dấu `sent_at`.
- **Bảng `processed_messages` ("inbox")** ở cả hai DB và `IInbox.TryMarkProcessedAsync` (`src/Shared/Inbox/Inbox.cs:54-75`, tức `EfInbox`): mỗi consumer ghi `(event_id, consumer_group)` đầu tiên trong transaction; trùng thì bỏ qua.
- Cả bốn điểm dual-write của phase 2 đã chuyển sang outbox + inbox: `POST /api/transfers` (`src/TransferService/Api/TransferEndpoints.cs:241-251`), `TransferRequestedHandler`, `CreditRequestedHandler` (`src/AccountService/Consumers/`), `TransferEventHandler` (`src/TransferService/Saga/TransferEventHandler.cs`).
- API hết nhánh `503 "publish failed"`: Kafka tắt thì API vẫn trả `202`.

Quyết định thiết kế đầy đủ (và các vấn đề còn mở) nằm ở `docs/adr/0003-outbox-and-idempotent-consumers.md`.

## 2. Khái niệm Kafka (và các khái niệm đi kèm)

### 2.1 Nhắc lại dual-write và outbox đóng từng lỗ thế nào

Phase 2: "commit DB rồi mới publish" (hoặc ngược lại) là hai thao tác trên hai hệ thống khác nhau, không có transaction chung. Chết ở giữa thì một bên đã đổi, bên kia chưa. Bảng dưới đối chiếu bốn điểm của bài 02 với cách phase 3 xử lý:

| Điểm (bài 02, mục 2.7) | Phase 2: chết / Kafka lỗi ở giữa thì sao | Phase 3: outbox xử lý ra sao |
|---|---|---|
| 1. `POST /api/transfers` | Transfer kẹt `PENDING` mãi, hoặc bị đánh dấu `FAILED` dù message đã tới broker | Insert `transfers` + `outbox_messages` cùng một transaction (`TransferEndpoints.cs:241-251`). Chết trước commit: không có gì cả (client không nhận 202). Chết sau commit: cả hai đều có, relay sẽ gửi khi sống lại. Kafka tắt: API vẫn `202`, dòng nằm chờ |
| 2. Trừ tiền | Tiền đã trừ nhưng `AccountDebited` / `CreditRequested` mất vĩnh viễn, vì lần đọc lại rơi vào nhánh "trùng" không publish gì | Số dư + ledger + inbox + 2 dòng outbox cùng commit (`TransferRequestedConsumer.cs:44-117`). Đọc lại message: inbox báo trùng, bỏ qua; **nhưng hai dòng outbox đã có sẵn** nên relay vẫn gửi. "Trùng" nay thật sự nghĩa là "đã lo xong" |
| 3. Cộng tiền | `AccountCredited` mất, transfer kẹt `DEBITED` | Y hệt điểm 2 (`CreditRequestedConsumer.cs:36-99`) |
| 4. Event cuối | `transfer.completed` / `transfer.failed` không bao giờ gửi vì lần đọc lại thành no-op | `UPDATE` trạng thái + dòng outbox cùng transaction (`TransferEventHandler.cs:66-73`, `AddOutgoingToOutbox` ở dòng 119-146) |

Ý chính: **chỉ ghi ở một nơi là DB**. Việc "báo cho Kafka" trở thành một việc riêng, lặp lại được, làm sau.

Cái giá: event có thể bị gửi **hơn một lần** (mục 2.2), nên mọi consumer phải chịu được trùng (mục 2.3).

### 2.2 Vòng lặp relay (`OutboxPublisher`)

Một vòng (`OutboxPublisher.cs:55-101`, `PublishBatchAsync` dòng 106-171):

```
loop:
   BEGIN
   SELECT * FROM outbox_messages WHERE sent_at IS NULL
          ORDER BY id LIMIT 100 FOR UPDATE SKIP LOCKED        (dòng 115-123)
   foreach row (theo id):
       await ProduceAsync(...)         đợi broker ack (Acks=All) (dòng 139)
       ok   -> row.SentAt = now
       lỗi  -> attempts++, last_error = ..., DỪNG batch         (dòng 149-156)
   SaveChanges + COMMIT                (kể cả khi có lỗi)       (dòng 162-163)
   lỗi  -> backoff 1s, 2s, 4s ... tối đa 30s
   hết việc -> chờ tín hiệu (commit vừa ghi outbox) tối đa 500 ms (dòng 81)
```

Từng chi tiết:

- **`FOR UPDATE SKIP LOCKED`**: `FOR UPDATE` khoá các dòng đã chọn tới khi transaction kết thúc; `SKIP LOCKED` làm relay thứ hai (nếu bạn chạy hai instance) **bỏ qua** các dòng đang bị khoá thay vì chờ hay gửi lại. Hai instance không bao giờ cùng lấy một dòng.
- **Điều kiện là `sent_at IS NULL`**, không phải "id lớn hơn id gửi gần nhất". Sequence cấp id lúc insert chứ không phải lúc commit: transaction cấp id 10 có thể commit sau transaction cấp id 11. Nếu dùng mốc id thì dòng 10 sẽ bị bỏ sót mãi. Dùng cờ `sent_at` thì dòng 10 xuất hiện vào vòng sau và được gửi.
- **Dừng batch khi một dòng lỗi** (dòng 154-155): nếu dòng 5 lỗi mà gửi tiếp dòng 6, hai event cùng key có thể tới Kafka sai thứ tự. Dừng, commit những dòng đã gửi (để không gửi lại chúng), thử lại từ dòng lỗi sau backoff. Đó là lý do `SaveChanges` + `Commit` chạy cả khi có lỗi và dùng `CancellationToken.None` (dòng 159-163).
- **At-least-once**: `sent_at` chỉ ghi **sau khi** broker ack. Chết ngay giữa "broker ack" và "commit `sent_at`" thì transaction rollback, dòng vẫn `sent_at IS NULL`, lần sau gửi lại: **cùng `event_id`, đúng cùng các byte** (cột `payload` là `bytea` lưu sẵn byte đã serialize, relay không serialize lại). Không bao giờ mất, đôi khi trùng.
- **Một dòng độc chặn cả outbox** (dòng 173-190): dòng không bao giờ gửi được (payload quá lớn, topic không tồn tại) sẽ bị thử lại mãi và chặn mọi dòng sau nó. Cố ý **không bỏ qua** (bỏ qua = mất event hoặc đảo thứ tự); từ lần thử thứ 10 log chuyển sang `Critical`. Xem mục 3.
- **Dọn dẹp**: dòng đã gửi quá 7 ngày bị xoá (`DeleteOldSentRowsAsync`, dòng 192-205).

### 2.3 At-least-once + inbox = "exactly-once về mặt hiệu ứng"

Ta không có (và không cần) "exactly-once delivery". Có hai nguồn trùng thật: (a) consumer chết sau commit DB, trước commit offset, nên message được đọc lại; (b) relay gửi lại như mục 2.2. Cách xử lý: biến "xử lý một message" thành một **transaction DB duy nhất** có dòng inbox.

Thứ tự bắt buộc trong `TransferRequestedHandler.HandleAsync` (code phase 3, `git show df7918e:src/AccountService/Consumers/TransferRequestedConsumer.cs`; nay là `TransferRequestedHandler.cs`):

```
BEGIN                                                      (dòng 44)
  1. INSERT INTO processed_messages ... ON CONFLICT DO NOTHING   (dòng 47)
        0 dòng -> trùng -> rollback, return -> worker commit offset
  2. kiểm tra hợp lệ                                       (dòng 56)
  3. UPDATE accounts ... WHERE balance >= @amount          (dòng 66)
  4. ledger_entries + 5. outbox_messages (2 dòng)          (dòng 73-99)
  SaveChanges                                              (dòng 103)
COMMIT  (một lần, tất cả cùng lúc)                         (dòng 117)
-- rồi worker (KafkaConsumerWorker, phase 3) mới commit offset              (KafkaConsumerWorker.cs:224)
```

- Dòng inbox và thay đổi nghiệp vụ **cùng commit hoặc cùng rollback**, nên "có trong inbox" luôn nghĩa là "đã áp dụng đầy đủ". Không bao giờ có trạng thái "đánh dấu rồi mà chưa làm".
- **Insert inbox trước tiên** có chủ ý: nếu hai consumer cùng xử lý một message (consumer "zombie" lúc rebalance), transaction thứ hai bị chặn ở `INSERT` tới khi transaction đầu commit, rồi nhận 0 dòng và bỏ qua. Nó không bao giờ tới được bước trừ tiền.
- `ON CONFLICT DO NOTHING` thay vì "SELECT rồi INSERT": nguyên tử, không có khe hở giữa kiểm tra và ghi (`Inbox.cs:63-69`). Khoá chính là **`(event_id, consumer_group)`**: hai group khác nhau cùng đọc một event vẫn mỗi group xử lý một lần.
- Mọi nhánh (kể cả "không đủ tiền", "message không hợp lệ") đều ghi inbox rồi commit, và đẩy `AccountDebitFailed` qua outbox (`CommitDebitFailedAsync`, dòng 139-156). Lỗi tạm thời thì **ném exception**: rollback cả dòng inbox, worker retry.
- Lớp bảo vệ thứ hai vẫn giữ: unique `ledger_entries(transfer_id, type)` (`AccountDbContext.cs:42`) bắt trường hợp cùng lệnh nhưng `eventId` khác (`TransferRequestedConsumer.cs:105-114`). Bạn sẽ thấy nó ở mục 4.2.

Kết quả: message có thể tới nhiều lần, nhưng số dư và event đi ra chỉ thay đổi một lần. Đó là **exactly-once effect** dựng trên at-least-once.

### 2.4 Vì sao `EnableIdempotence = true` KHÔNG đủ

`KafkaConfigFactory.cs:20-25` đã bật `Acks=All` + `EnableIdempotence`. Nhiều người nghĩ thế là hết trùng. Không:

- Producer idempotent gắn (producer id, sequence) cho từng message trên từng partition. Broker loại được bản trùng **do client tự retry trong cùng một phiên producer** (ví dụ ack bị mất, librdkafka gửi lại).
- Nhưng **producer id chỉ sống trong một phiên**. Relay chết và khởi động lại là producer id mới: broker coi lần gửi lại là message mới. Hoặc `ProduceAsync` báo timeout dù message đã vào broker, relay gửi lại ở vòng sau: cũng là hai lần "gửi" độc lập từ góc nhìn broker.
- Idempotence bảo vệ **thứ tự và trùng ở tầng giao vận**; còn trùng ở tầng ứng dụng (cùng một `eventId` do hai lần gửi) chỉ inbox xử lý được.

Nói cách khác: idempotent producer và idempotent consumer giải hai bài toán khác nhau. Dự án giữ cả hai.

(Kafka transactions / `IsolationLevel.ReadCommitted` chỉ cho exactly-once khi cả đầu vào lẫn đầu ra đều là Kafka. Ở đây trạng thái nằm trong Postgres nên không dùng; ADR 0003 mục 4.)

### 2.5 Crash ở từng bước thì sao?

Xét một message `TransferRequested` đi qua consumer:

| Chết ngay sau bước | Trạng thái | Sau khi khởi động lại |
|---|---|---|
| Nhận message, chưa `BEGIN` | Chưa có gì | Đọc lại message, xử lý bình thường |
| Insert inbox / UPDATE / ledger / outbox, **chưa commit** | Postgres thấy kết nối đứt, rollback tất cả (kể cả inbox) | Giống dòng trên: xử lý lại từ đầu, không mất, không trùng |
| **Commit DB xong**, chưa commit offset | Tiền đã trừ, 2 dòng outbox đã có, inbox đã có | Message được đọc lại, inbox báo trùng, bỏ qua, commit offset. Relay gửi hai dòng outbox (chuyện của relay, độc lập). Số dư không đổi lần hai |
| Commit offset xong | Mọi thứ xong | Không đọc lại |

Và với relay:

| Chết ngay sau bước | Hậu quả |
|---|---|
| Đang `ProduceAsync`, chưa có ack | Dòng vẫn `sent_at IS NULL`; gửi lại; có thể message đã vào broker nên có bản trùng (inbox lo) |
| Broker đã ack, **chưa commit `sent_at`** | Gửi lại một lần nữa: bản trùng cùng `event_id` và cùng byte (inbox lo) |
| Commit `sent_at` xong | Xong |

Nhận xét: không có điểm chết nào làm **mất** event hay trừ tiền hai lần; thứ duy nhất có thể xảy ra là **trùng message**, và đó là việc của inbox.

Ngoại lệ API (trong tầm hiểu biết, không phải lỗi của outbox): nếu `POST /api/transfers` đã commit nhưng chết trước khi trả `202`, client không biết transfer đã tạo; nếu nó gọi lại, sẽ tạo transfer thứ hai (API chưa có idempotency key). Đây là chuyện ở tầng HTTP, ngoài phạm vi MVP.

## 3. Vì sao làm như vậy, và những giới hạn cần biết

- **Outbox thay vì "publish rồi mới commit" hoặc ngược lại**: không thứ tự nào của hai thao tác độc lập là an toàn (bài 02, mục 2.7). Outbox đổi "hai hệ thống" thành "một DB + một tiến trình lặp lại được".
- **Payload là `bytea` lưu đúng byte**: relay không cần biết kiểu CLR, và byte của lần gửi lại giống hệt lần đầu. Đọc bằng mắt: `SELECT convert_from(payload,'UTF8') FROM outbox_messages;`.
- **Giá phải trả**: thêm một bước relay (thường vài ms nhờ tín hiệu, tối đa ~500 ms), thêm hai bảng, và consumer bắt buộc idempotent.

Các vấn đề còn mở (ADR 0003, mục "Vấn đề mở"), những điều **sẽ** làm bạn bất ngờ nếu không biết:

1. **`id` không phải thứ tự commit** (vấn đề mở 1). Giao dịch A lấy id 10, B lấy id 11, B commit trước: relay gửi 11 rồi mới 10. Chấp nhận được với saga hiện tại vì: các dòng cùng một transaction luôn nằm cùng batch theo đúng thứ tự id; hai dòng cùng key nhưng khác transaction là hai transfer đồng thời, vốn không có thứ tự; tính đúng của số dư dựa vào `UPDATE` có điều kiện (ADR 0002), không dựa vào thứ tự. Với **hai relay**, thêm một nguồn đảo thứ tự nữa (hai batch khác nhau gửi song song). Cách giảm: `pg_try_advisory_lock` chỉ cho một relay chạy, nhưng đó là tuỳ chọn, chưa làm.
2. **Một dòng "độc" chặn cả outbox** (vấn đề mở 2), như đã nói ở mục 2.2. Không có DLQ ở phase 3; phase 4 sẽ xem lại. Cho tới lúc đó, cách phát hiện là query `attempts` / `last_error` (mục 4.1) và log `Critical`.
3. **Đổi tên consumer group làm mất chống trùng** (vấn đề mở 6). Đây là chuyện **đã xảy ra thật** ở dự án này: trong phase 2, các group được đổi sang tên mới (`{service}.{topic}`). Group mới không có offset đã commit, mà `AutoOffsetReset = Earliest` (`KafkaConfigFactory.cs:69`) nên nó sẽ đọc lại toàn bộ topic từ đầu, kể cả các event cũ. Khi đó chưa có inbox, và khoá inbox lại có `consumer_group`, nên nếu đổi tên group *sau này* thì mọi event cũ trông như mới, y như vậy. Lần đó nhóm phải **tự tay reset offset về `latest`** để group mới không xử lý lại event cũ. Bài học: tên group là một phần của "danh tính" dữ liệu đã xử lý; đổi nó là một lần replay có chủ ý, không phải refactor vô hại.
4. **`processed_messages` không bao giờ bị xoá** trong MVP (vấn đề mở 5): nếu xoá sớm hơn retention của topic (7 ngày), replay sẽ xử lý lại event cũ.
5. **Transaction của relay mở trong lúc gọi mạng** và **gửi tuần tự** (vấn đề mở 3, 4): với Kafka tắt, một vòng giữ khoá dòng khoảng `MessageTimeoutMs` (15 s). Bạn sẽ thấy điều này ở thí nghiệm 4.1: `attempts` vẫn là 0 trong hơn 10 giây rồi mới thành 1.

## 4. Tự kiểm chứng

Điều kiện: `make up`, rồi hai terminal chạy `dotnet run --project src/AccountService` (cổng 5002) và `dotnet run --project src/TransferService` (cổng 5001). Dùng tài khoản demo Alice và Bob:

```bash
A=11111111-1111-1111-1111-111111111111   # Alice
B=22222222-2222-2222-2222-222222222222   # Bob
```

### 4.1 Thí nghiệm: tắt Kafka, API vẫn sống

Đây là bài 3 "Bonus" của bài 02, giờ có kết quả khác hẳn.

```bash
docker stop tm-kafka

curl -si -X POST localhost:5001/api/transfers -H 'Content-Type: application/json' \
  -d "{\"fromAccountId\":\"$A\",\"toAccountId\":\"$B\",\"amount\":10.00}"
```

Kỳ vọng: `HTTP/1.1 202 Accepted`, body `{"transferId":"01a28252-...","status":"PENDING"}`. Không có 503, không có `FAILED`. Phase 2 ở đây trả 503.

Xem dòng đang chờ trong outbox của Transfer Service:

```bash
docker exec tm-postgres psql -U postgres -d transfer_db -c \
 "SELECT id, topic, event_type, attempts, sent_at, left(last_error,70) AS last_error
  FROM outbox_messages WHERE sent_at IS NULL;"
```

```
 id |       topic        |    event_type     | attempts | sent_at | last_error
----+--------------------+-------------------+----------+---------+------------
  5 | transfer.requested | TransferRequested |        0 |         |
```

Đợi khoảng 15-25 giây (producer chờ tới `MessageTimeoutMs` = 15 s mới báo lỗi) rồi chạy lại query:

```
 id | attempts |        last_error
----+----------+--------------------------
  5 |        1 | Local: Message timed out
```

Log Transfer Service in ra: `Outbox: sending TransferRequested ... (row 5) to transfer.requested failed, attempt 1: Local: Message timed out. Stopping this batch to keep the order`. Trạng thái transfer vẫn `PENDING` (`GET /api/transfers/{id}`). Số dư Alice chưa đổi.

Bật Kafka lại:

```bash
docker start tm-kafka
# đợi khoảng 30-40 giây (broker khởi động + relay backoff + consumer nối lại)
curl -s localhost:5001/api/transfers/<transferId>
```

Kỳ vọng: `"status":"COMPLETED"`. Trong outbox, dòng 5 giờ có `sent_at` khác NULL và `attempts` bằng số lần đã thử (lần chạy thật của tôi: 2), kèm một dòng `TransferCompleted` mới do chính saga sinh ra. Số dư Alice giảm 10.00. Không có gì mất, không có thao tác thủ công nào.

### 4.2 Thí nghiệm: replay cùng một message, inbox chặn

Lấy đúng các byte của event đã gửi (từ outbox) và bắn lại vào topic bằng `kafka-console-producer`:

```bash
P=$(docker exec tm-postgres psql -U postgres -d transfer_db -At -c \
  "SELECT convert_from(payload,'UTF8') FROM outbox_messages WHERE event_type='TransferRequested' ORDER BY id DESC LIMIT 1")
echo "$P"        # xem lại, có eventId, correlationId...

# trước:
docker exec tm-postgres psql -U postgres -d account_db -At -c \
  "SELECT balance FROM accounts WHERE id='$A'; SELECT count(*) FROM processed_messages; SELECT count(*) FROM outbox_messages;"

echo "$A|$P" | docker exec -i tm-kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic transfer.requested \
  --property parse.key=true --property key.separator='|'
```

(Key là `fromAccountId`, đúng như bảng key ở bài 02.) Đợi vài giây rồi chạy lại query "trước": số dư, số dòng `processed_messages` và `outbox_messages` **không đổi**. Log Account Service:

```
Duplicate TransferRequested 9b170826-... for transfer 01a28252-...: already processed, skipped
```

`kafka-consumer-groups.sh --describe --group account-service.transfer-requested` cho thấy `LAG = 0`: offset **vẫn được commit** (nhánh trùng `return` bình thường), message trùng không kẹt partition.

Phần thưởng, **cùng lệnh nhưng `eventId` khác** (chạm lớp bảo vệ thứ hai là ledger unique):

```bash
P2=${P//<eventId-cũ>/aaaaaaaa-0000-0000-0000-000000000001}   # thay eventId trong JSON
echo "$A|$P2" | docker exec -i tm-kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic transfer.requested \
  --property parse.key=true --property key.separator='|'
```

Log Account Service: `Transfer 01a28252-... already debited, skipping duplicate aaaaaaaa-...` (mức Warning). Lần này inbox không biết eventId mới, nhưng `INSERT ledger_entries` vi phạm unique `(transfer_id, type)`, Postgres huỷ transaction, rollback cả `UPDATE` số dư. Số dư vẫn không đổi, và số dòng `processed_messages` cũng không tăng (inbox đã rollback cùng).

### 4.3 Nhìn tận mắt hai bảng mới

```bash
docker exec tm-postgres psql -U postgres -d account_db -c "\d outbox_messages"
docker exec tm-postgres psql -U postgres -d account_db -c \
  "SELECT event_id, consumer_group FROM processed_messages ORDER BY processed_at DESC LIMIT 5;"
```

Chú ý partial index `ix_outbox_messages_unsent ... WHERE sent_at IS NULL`: index chỉ chứa dòng chưa gửi, nên nhỏ và nhanh dù bảng có hàng triệu dòng đã gửi. `event_id` có unique index riêng.

## 5. Bài tập

**Bài 1 – Tái hiện dual-write của bài 02, lần này không mất tiền.** Làm lại bài 3 của bài 02 trên code phase 3: chèn `await Task.Delay(15000, ct);` ngay trước `await tx.CommitAsync(ct)` ở cuối `TransferRequestedHandler.HandleAsync`, gửi một transfer, `kill -9` Account Service trong lúc đợi, rồi khởi động lại.
- Gợi ý: hãy dự đoán trước: ledger của Alice có dòng `DEBIT` không? Có dòng nào trong `outbox_messages` / `processed_messages` của `account_db` không? Transfer ở trạng thái nào lúc chưa khởi động lại, và sau khi khởi động lại? Thử lại với `Task.Delay` đặt **ngay sau** `CommitAsync` và so sánh: tiền đã trừ, vậy event có mất không, và lần đọc lại message đi vào nhánh nào?

**Bài 2 – Quan sát trùng do relay.** Làm cho relay "gửi được nhưng quên đánh dấu": tạm thêm `throw new InvalidOperationException("crash");` ngay sau vòng `foreach` trong `PublishBatchAsync`, trước `SaveChangesAsync` (dòng 162), chạy Transfer Service, gửi một transfer.
- Gợi ý: topic `transfer.requested` sẽ có bao nhiêu message cho transfer đó (Kafka UI → Topics → Messages, so sánh `eventId`)? Số dư Alice bị trừ mấy lần? Xem log Account Service để biết nhánh nào đã chặn. Rồi trả lại code như cũ. Câu hỏi nâng cao: nếu bạn tắt `EnableIdempotence` thì kết quả có khác không? Vì sao (mục 2.4)?

**Bài 3 – Một dòng "độc".** Chèn tay một dòng outbox vào `transfer_db` trỏ tới topic không tồn tại (`INSERT INTO outbox_messages (event_id, topic, message_key, event_type, payload, created_at) VALUES (gen_random_uuid(), 'no.such.topic', 'k', 'X', '\x7b7d', now());`), rồi gửi một transfer bình thường.
- Gợi ý: transfer mới có hoàn thành không? Dòng độc có id nhỏ hơn hay lớn hơn dòng của transfer? Xem `attempts` tăng và log chuyển sang `Critical` sau lần thử thứ 10. Đọc `docs/adr/0003-outbox-and-idempotent-consumers.md` mục 2 và "Vấn đề mở" 2, rồi suy nghĩ vì sao tự động bỏ qua dòng này là sai. Cách dọn: xoá dòng đó bằng tay.
  (Lưu ý Kafka có thể tự tạo topic nếu bật auto-create; repo này tắt nó, nên ở đây lỗi sẽ xảy ra.)

**Bài 4 – Đổi tên group.** Đổi tạm tên group của `account-service.transfer-requested` (sửa `ConsumerGroups.For` / `ConsumerGroupNames.For`), khởi động lại Account Service mà **không** reset offset.
- Gợi ý: group mới sẽ đọc từ đâu (xem `AutoOffsetReset` trong `KafkaConfigFactory.cs`)? Số dư Alice thay đổi không, vì lớp nào ngăn trừ tiền hai lần (inbox còn hiệu lực không, khi khoá chứa `consumer_group`)? Dùng `kafka-consumer-groups.sh --reset-offsets --to-latest --execute` để dọn như nhóm đã làm ở phase 2. Trả lại tên cũ khi xong.
