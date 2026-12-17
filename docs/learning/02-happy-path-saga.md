# Bài 02 – Happy path: saga theo choreography (Phase 2)

> **Lưu ý (cập nhật sau phase 3):** bài này mô tả code ở **phase 2** (commit `a85aa0c`). Từ đó code đã đổi: mọi chỗ `PublishAsync` trực tiếp sau khi commit DB đã được thay bằng **transactional outbox** + `processed_messages` (xem [bài 03](03-outbox-idempotency.md)), và nhánh `503 "publish failed"` của API đã bị bỏ. Những chỗ trỏ tới code **không còn tồn tại** được ghi rõ là "ở phase 2 (commit `a85aa0c`)" (xem bằng `git show a85aa0c:<đường dẫn>`); các tham chiếu tới code còn tồn tại đã được cập nhật số dòng.

> **Cập nhật sau phase 4:** các lớp đã đổi tên và tách ra. `TransferRequestedConsumer` → `TransferRequestedHandler`, `CreditRequestedConsumer` → `CreditRequestedHandler` (cùng thư mục `src/AccountService/Consumers/`, cùng triển khai `IKafkaHandler<TEvent>`). Vòng lặp consume nay nằm ở `KafkaWorkerBase<TEvent>`; `KafkaConsumerWorker<TEvent>` chỉ còn chính sách lỗi của topic gốc, cộng thêm `KafkaRetryWorker<TEvent>` cho topic `.retry` (xem [bài 04](04-saga-compensation-retry-dlq.md)). `GetRetryDelay` đã bị xoá (thay bằng `KafkaRetryOptions.GetInPlaceDelay`). **Mọi chỗ trỏ `TransferRequestedConsumer.cs:N`, `CreditRequestedConsumer.cs:N`, `KafkaConsumerWorker.cs:N` trong bài này là số dòng của code phase 3 (commit `df7918e`)**: xem bằng `git show df7918e:src/AccountService/Consumers/TransferRequestedConsumer.cs` hoặc `git show df7918e:src/Shared/Kafka/KafkaConsumerWorker.cs`. Tên lớp không kèm số dòng đã được sửa theo code hiện tại.

## 1. Đã làm gì

Lần đầu tiên tiền thật sự "chạy" qua Kafka. Hai service mới, mỗi service một database riêng, chỉ nói chuyện với nhau qua topic:

- **Transfer Service** (`src/TransferService`, cổng 5001): `POST /api/transfers` ghi dòng `PENDING` vào `transfer_db`, publish `TransferRequested` (ở phase 2 publish trực tiếp; giờ là ghi vào outbox, bài 03), trả `202 Accepted`. Sau đó nó consume 5 topic kết quả của Account Service và đẩy trạng thái transfer đi tiếp (`PENDING → DEBITED → COMPLETED`), cuối cùng publish `TransferCompleted` / `TransferFailed`.
- **Account Service** (`src/AccountService`, cổng 5002): consume `transfer.requested` để **trừ tiền**, consume `account.credit-requested` để **cộng tiền**, mỗi bước ghi sổ cái (`ledger_entries`) trong cùng transaction với việc đổi số dư rồi publish event kết quả. Có thêm API đọc: `GET /api/accounts`, `/api/accounts/{id}`, `/api/accounts/{id}/ledger`.
- **`KafkaConsumerWorker<TEvent>`** (`src/Shared/Kafka/KafkaConsumerWorker.cs`): ở phase 2/3 là khung chung cho mọi consumer (consume → xử lý → commit, retry khi lỗi). Từ phase 4 vòng lặp chung nằm ở `KafkaWorkerBase`, `KafkaConsumerWorker` chỉ giữ chính sách lỗi (bài 04).
- **`TransferStateMachine`** (`src/TransferService/Saga/TransferStateMachine.cs`): bảng chuyển trạng thái xử lý event tới lệch thứ tự.

Cố ý **chưa** làm (và bài này chỉ ra chỗ hở): outbox, `processed_messages` (phase 3), hoàn tiền / retry / DLQ (phase 4), Redis và FE (phase 5).

## 2. Khái niệm Kafka

### 2.1 Saga theo choreography: không có nhạc trưởng

Một lần chuyển tiền chạm hai database của hai service. Không có transaction nào bao được cả hai, nên chia thành các bước nhỏ, mỗi bước là một transaction cục bộ, nối với nhau bằng event. Có hai kiểu:

- **Orchestration**: một service "nhạc trưởng" ra lệnh từng bước (trừ đi, rồi cộng đi...) và theo dõi tiến độ.
- **Choreography** (dự án này dùng): không ai chỉ huy. Mỗi service lắng nghe event mình quan tâm, làm phần việc của mình rồi publish event tiếp theo. "Luồng" chỉ tồn tại ngầm trong việc service nào subscribe topic nào.

Ưu: ít coupling, thêm người nghe mới (ví dụ Notification) không phải sửa ai. Nhược: muốn biết "luồng chuyển tiền chạy thế nào" phải ráp từ nhiều file, và không có chỗ nào duy nhất biết toàn cảnh. Dự án giải quyết bằng việc Transfer Service giữ trạng thái tổng của transfer (`PENDING/DEBITED/COMPLETED/...`) dựa trên event kết quả.

### 2.2 Luồng đầy đủ: ai publish gì, key là gì

```
Client        Transfer Service            Kafka                       Account Service
  |  POST /api/transfers  |                  |                               |
  |---------------------->| INSERT transfers (PENDING)                       |
  |                       |-- TransferRequested --> transfer.requested       |
  |                       |   key = fromAccountId  |                         |
  |<-- 202 {transferId} --|                  |--------------------- consume -|
  |                       |                  |   group account-service.*    |
  |                       |                  |   BEGIN; UPDATE balance-- (cond.);
  |                       |                  |   INSERT ledger DEBIT; COMMIT |
  |                       |                  |<-- AccountDebited ------------| account.debited
  |                       |                  |    key = transferId           |
  |                       |                  |<-- CreditRequested -----------| account.credit-requested
  |                       |                  |    key = toAccountId          |
  |                       |                  |--------------------- consume -|  (CreditRequestedHandler)
  |                       |                  |   BEGIN; UPDATE balance++;    |
  |                       |                  |   INSERT ledger CREDIT; COMMIT|
  |                       |                  |<-- AccountCredited -----------| account.credited
  |                       |                  |    key = transferId           |
  |        consume account.debited / account.credited (mỗi topic một group transfer-service.*)
  |                       | UPDATE transfers SET status ... WHERE status IN (...)
  |                       |-- TransferCompleted --> transfer.completed       |
  |                       |   key = transferId  (Notification đọc ở phase 5) |
  |-- GET /api/transfers/{id} --> status = COMPLETED                         |
```

Nhánh lỗi trừ tiền (có thật trong code phase 2): không đủ tiền / tài khoản không tồn tại / bị khoá → Account Service publish `AccountDebitFailed` (key = `transferId`) lên `account.debit-failed`, Transfer Service chuyển `PENDING → FAILED` và publish `TransferFailed`. Nhánh credit lỗi + hoàn tiền (`credit-failed`, `refund-requested`, `refunded`) mới là `TODO phase 4`.

**Vì sao mỗi key như vậy?** (`docs/adr/0001-event-contracts.md` mục 3, `docs/adr/0002-balance-concurrency.md` mục 1)

| Event | Topic | Key | Lý do chọn key |
|---|---|---|---|
| `TransferRequested` | `transfer.requested` | `fromAccountId` | Mọi lệnh trừ tiền của một tài khoản vào cùng partition, được xử lý theo thứ tự gửi. Ở phase 2 publish trực tiếp ở `TransferEndpoints.cs:91` (commit `a85aa0c`); giờ ghi vào outbox ở `src/TransferService/Api/TransferEndpoints.cs:247` |
| `AccountDebited` | `account.debited` | `transferId` | Các event của cùng một transfer cùng partition thì giữ thứ tự. ở phase 2: `TransferRequestedConsumer.cs:83`; giờ outbox, dòng 82 |
| `CreditRequested` | `account.credit-requested` | `toAccountId` | Mọi lệnh cộng tiền của một tài khoản đích vào cùng partition. ở phase 2: `:94`; giờ outbox, dòng 93 |
| `AccountCredited` | `account.credited` | `transferId` | ở phase 2: `:73`; giờ outbox, `CreditRequestedConsumer.cs:79` |
| `TransferCompleted/Failed` | `transfer.completed/failed` | `transferId` | ở phase 2: `:126`; giờ outbox, `src/TransferService/Saga/TransferEventHandler.cs:144` |

Key chỉ cho **thứ tự trong một partition của một topic**. Nó *không* chống được race giữa các topic: một tài khoản bị trừ (topic A), được cộng (topic B) cùng lúc. Chống race là việc của DB (mục 2.6).

Chú ý `CreditRequested` là **lệnh gửi cho chính Account Service** (Account → Account): nó là cách saga tự "lên lịch" bước kế tiếp qua Kafka thay vì gọi hàm trực tiếp, nhờ vậy bước cộng tiền có offset, retry và scale độc lập với bước trừ tiền.

### 2.3 Consumer group theo service, và vì sao hai service cùng nhận đủ message

Tên group là **định danh "ai đang đọc"**, và offset được lưu theo bộ ba `(group, topic, partition)`:

- Account Service: mỗi topic một group, tên dạng `{service}.{topic}` (`src/Shared/Kafka/ConsumerGroupNames.cs`): `account-service.transfer-requested`, `account-service.account-credit-requested`. Tách group theo topic để một consumer vào/ra không làm rebalance các topic khác.
- Transfer Service: `transfer-service.account-debited`, `transfer-service.account-debit-failed`, `transfer-service.account-credited`, `transfer-service.account-credit-failed`, `transfer-service.account-refunded` (`src/TransferService/Consumers/AccountResultConsumers.cs`).

Hai quy tắc từ bài 01 áp dụng ở đây:

1. **Cùng group → chia nhau partition.** Chạy 2 instance Account Service, 3 partition của `transfer.requested` được chia cho 2 instance; mỗi message chỉ một instance xử lý. Đó là scale ngang.
2. **Khác group → mỗi group đọc đủ mọi message, độc lập offset.** Hôm nay mỗi topic chỉ có một group đọc, nên chưa thấy rõ. Nhưng giả sử Notification Service (phase 5) đọc `transfer.completed` bằng group `"notification-service"`, hoặc một service audit đọc `transfer.requested` bằng group riêng: cả hai nhận *mọi* message, mỗi bên có con trỏ offset riêng, bên chậm không làm bên nhanh chậm theo. Đây là điểm khác căn bản giữa Kafka và hàng đợi (queue) truyền thống, nơi message bị lấy đi là mất khỏi hàng: ở Kafka, message nằm yên trong log, "đã đọc" chỉ là một con số offset của từng group.

Hệ quả thiết kế: **mỗi service một group id riêng, mọi instance của service dùng chung group id đó**. Nếu đặt nhầm hai service chung một group id thì chúng chia nhau message và mỗi service chỉ thấy một nửa. Nếu mỗi instance một group id khác nhau thì mọi instance đều xử lý mọi message (trừ tiền N lần!).

Quan sát thú vị khi chạy thật: mỗi `KafkaConsumerWorker` tạo **một consumer riêng cho một topic** (`KafkaConsumerWorker.cs:123-124` ở phase 3, `df7918e`; nay là `BuildConsumer`/`ConsumeLoopAsync` trong `KafkaWorkerBase.cs`), nên Account Service có 2 consumer và Transfer Service có 5 consumer, mỗi cái một `consumer-id` khác nhau nhưng cùng tên group (xem output mục 4).

### 2.4 Vòng lặp của `KafkaConsumerWorker`: consume → handle → commit

`src/Shared/Kafka/KafkaConsumerWorker.cs` ở phase 3 (`df7918e`; xem `git show df7918e:src/Shared/Kafka/KafkaConsumerWorker.cs`). Các số dòng dưới đây thuộc bản đó. Hiện nay vòng lặp nằm ở `KafkaWorkerBase.ConsumeLoopAsync`, còn phần xử lý lỗi (retry topic, DLQ, không còn retry vô hạn) ở bài 04:

```
Subscribe(topic)                                  (dòng 124)
loop:
   Consume(ct)          chặn tới khi có message   (dòng 135)
   Deserialize          hỏng -> poison, commit bỏ qua      (dòng 184-199)
   HandleAsync(...)     trong 1 DI scope/message (dòng 205-208)
      ok     -> Commit(offset+1)                  (dòng 223-224)
      throw  -> RetryLaterAsync                   (dòng 215-219, 227-271)
                  Seek về đúng offset đó, Delay 1s -> 2s -> 5s -> 5s...
```

Các điểm cần hiểu:

- **`Consume()` chặn**, nên `ExecuteAsync` bọc vòng lặp trong `Task.Run` (dòng 115-119): nếu không, `BackgroundService` đầu tiên chặn luôn việc khởi động cả host.
- **Mỗi message một DI scope** (dòng 205): `DbContext` (scoped) mới tinh cho mỗi message, không lẫn trạng thái giữa các message. Giống mỗi HTTP request một scope trong ASP.NET.
- **Lỗi → seek lùi + backoff, không commit**: `consumer.Seek(result.TopicPartitionOffset)` (dòng 259) đặt con trỏ đọc của partition về đúng message vừa lỗi, nên `Consume()` kế tiếp trả lại chính nó. Vì sao Seek thay vì vòng `while` retry ngay tại chỗ? Vì Seek vẫn quay lại gọi `Consume()`, nên consumer vẫn "còn sống" trong group (không vượt `max.poll.interval.ms`) và rebalance vẫn được xử lý. `_failures` (dòng 57) đếm số lần thử theo partition để chọn độ trễ (`GetRetryDelay`, dòng 107-112). Hạn chế đã ghi `TODO phase 4`: retry vô hạn và **chặn cả consumer** (dòng 268-270); một message hỏng chặn mọi partition của consumer đó. Phase 4 chuyển sang retry topic và DLQ.
- **Message không parse được** (`JsonException`, `UnknownEventTypeException`) là "poison message": retry bao nhiêu lần cũng hỏng, nếu không commit thì kẹt partition vĩnh viễn. Hiện tại log lỗi rồi commit bỏ qua (dòng 190-198); phase 4 sẽ gửi vào DLQ trước khi commit.
- **Commit thất bại** (thường do rebalance lấy mất partition) chỉ log cảnh báo (dòng 273-286): người sở hữu mới đọc lại message, tức là trùng, và handler phải chịu được việc trùng.

#### Vì sao tuyệt đối không commit offset trước khi DB commit?

Nhìn thứ tự trong code: `HandleAsync` (bao gồm `tx.CommitAsync`) **xong rồi** mới tới `Commit(consumer, result)` ở dòng 224. Thử đảo ngược:

| Thứ tự | Crash ngay giữa hai bước | Kết quả |
|---|---|---|
| Commit offset → ghi DB | Offset đã "đã đọc", DB chưa có gì | Khởi động lại bỏ qua message: **mất lệnh trừ tiền**, transfer treo mãi. At-most-once |
| Ghi DB → commit offset (đang dùng) | DB đã trừ tiền, offset chưa commit | Khởi động lại đọc lại message: **xử lý hai lần**. At-least-once |

Hệ thống tiền chọn at-least-once rồi bắt handler idempotent (xử lý hai lần = một lần). Ở phase 2, tầng chống trùng là unique index `ledger_entries(transfer_id, type)` (`AccountDbContext.cs:42`): lần ghi thứ hai vi phạm `23505`, bắt ở `TransferRequestedConsumer.cs:105` và `CreditRequestedConsumer.cs:90`, rollback (huỷ luôn cả `UPDATE` số dư), không publish gì, return để worker commit offset. Phase 3 thêm `processed_messages` làm tầng đầu tiên.

### 2.5 Máy trạng thái và event tới lệch thứ tự

Transfer Service nghe 5 topic khác nhau và Kafka **không** bảo đảm thứ tự giữa các topic. Với một transfer thành công, `account.credited` có thể được xử lý **trước** `account.debited`: hai event do hai bước độc lập của Account Service sinh ra, nằm ở hai topic với hai consumer chạy song song. Nên không thể viết "debited → DEBITED, credited → COMPLETED" một cách ngây thơ.

`TransferStateMachine.Evaluate(trạng_thái_hiện_tại, event)` (`TransferStateMachine.cs:66`; từ phase 3 có thêm trạng thái `REFUNDING`) là một hàm thuần: mọi cặp (trạng thái, event) đều có đáp án, thuộc 4 loại (`TransitionKind`, dòng 7-20): `Transition` (đổi trạng thái), `Duplicate` (event trùng), `Late` (event tới muộn, bước sau đã xong rồi), `Impossible` (tổ hợp không thể xảy ra, log Error). Ví dụ:

- `AccountDebited` khi đang `PENDING` → `DEBITED`; khi đã `COMPLETED` → `Late` (dòng 68-74).
- `AccountCredited` khi đang `PENDING` (tới trước debited) → thẳng `COMPLETED`, vì tiền đã thật sự chuyển (dòng 84-92).

**`COMPLETED` và `FAILED` là trạng thái hấp thụ (absorbing)**: một khi đã vào đó, không event nào đẩy transfer đi tiếp nữa; event tới muộn thành no-op. Điều quan trọng: no-op vẫn **return bình thường** để worker commit offset (`TransferEventHandler.cs:57-64`). Nếu handler ném exception vì "event này không hợp lệ ở trạng thái này", worker sẽ retry đúng message đó mãi mãi và kẹt cả partition. "Muộn" là chuyện bình thường của hệ phân tán, không phải lỗi.

Bảng đầy đủ nằm ở ADR 0001 mục 6.

### 2.6 `UPDATE` có điều kiện thay vì đọc-rồi-ghi (ADR 0002)

Số dư của một tài khoản bị đổi từ nhiều topic cùng lúc, thậm chí hai consumer cùng xử lý một partition trong lúc rebalance. Cách ngây thơ (read-modify-write):

```csharp
var acc = await db.Accounts.FindAsync(id);  // cả hai cùng đọc balance = 100
acc.Balance -= 30;                          // A tính 70, B tính 80 (trừ 20)
await db.SaveChangesAsync();                // ghi 70 rồi ghi 80: mất một lần trừ (lost update)
```

Cách của dự án (`src/AccountService/Data/BalanceCommands.cs:24-40`):

```sql
UPDATE accounts SET balance = balance - @amount, version = version + 1, updated_at = now()
WHERE id = @id AND status = 'ACTIVE' AND balance >= @amount;
```

Postgres khoá dòng khi `UPDATE`; transaction thứ hai chờ, rồi **đánh giá lại `WHERE` trên giá trị mới**. Không bao giờ có hai bên cùng thấy số dư cũ. Số dòng bị ảnh hưởng (`rows == 1`) chính là kết quả "trừ được hay không", không cần SELECT trước. Cộng tiền tương tự (`BalanceCommands.cs:48-58`). Thêm hai lớp lưới an toàn: unique index ledger (chống trừ trùng) và `CHECK (balance >= 0)` (`AccountDbContext.cs:22`).

Cùng kỹ thuật được dùng cho trạng thái transfer (`TransferEventHandler.cs:97-117`): `UPDATE transfers SET status = @new WHERE id = @id AND status IN (...)` với danh sách `IN` suy ra từ chính state machine (`AllowedFrom`, `TransferStateMachine.cs:123`). 0 dòng nghĩa là có consumer khác (của topic khác) vừa đổi trạng thái giữa lúc SELECT và UPDATE, nên đọc lại và quyết định lại (vòng `for` ở dòng 32, `MaxAttempts = 2`). Bạn sẽ thấy nó xảy ra thật ở mục 4.

### 2.7 Dual-write: lỗ hổng cố ý để lại cho phase 3

Mỗi chỗ trong code vừa **ghi DB** vừa **publish Kafka** là hai thao tác riêng biệt, không có transaction chung. Nếu tiến trình chết, hoặc Kafka lỗi, đúng vào khoảng giữa hai thao tác thì DB nói một đằng, Kafka nói một nẻo. `KafkaEventPublisher.cs` (comment `remarks`) và comment ở từng chỗ đều thừa nhận điều này. Có 4 điểm cụ thể (**số dòng dưới đây là của code ở phase 2, commit `a85aa0c`**; xem lại bằng `git show a85aa0c:<đường dẫn>`. Giờ cả bốn đã được vá bằng outbox, xem bài 03 mục 2.1):

**Điểm 1: Transfer Service tạo transfer** (ở phase 2 (commit `a85aa0c`): `TransferEndpoints.cs:72` ghi DB, `:91` publish)
- Process chết giữa dòng 72 và 91: transfer nằm ở `PENDING` mãi mãi, Account Service không bao giờ biết. Không ai phát hiện.
- Kafka không nhận kịp (timeout) → vào `catch` (dòng 93): đánh dấu `FAILED` ở dòng 99-104 và trả 503. Nhưng **timeout không có nghĩa là message không tới broker**. Nếu message thật ra đã vào, Account Service vẫn trừ tiền Alice, còn transfer đã `FAILED`: `AccountDebited` bị coi là `Late`, `AccountCredited` rơi vào `Impossible` (dòng 84-92 `TransferStateMachine.cs`): tiền đã chuyển nhưng trạng thái nói "thất bại". Comment ở dòng 95-97 nói đúng chuyện này.

**Điểm 2: trừ tiền** (ở phase 2: `src/AccountService/Consumers/TransferRequestedConsumer.cs:71` commit DB, `:83` và `:94` publish)
- Chết ngay sau `CommitAsync` ở dòng 71: tiền Alice đã bị trừ, ledger có dòng `DEBIT`, nhưng không có `AccountDebited` lẫn `CreditRequested`. Offset chưa commit nên message được đọc lại, nhưng lần này `TryDebitAsync` + insert ledger vi phạm unique index → nhánh "trùng" (dòng 58-68): rollback, **không publish gì**, return, commit offset. Sự kiện mất vĩnh viễn, tiền "treo" (đã trừ, không ai cộng cho Bob), transfer kẹt ở `PENDING`. Comment ở dòng 63-65 mô tả đúng kịch bản này.
- Cùng hậu quả nếu `PublishAsync` ở dòng 83 ném exception (Kafka sập): worker retry → lần sau rơi vào nhánh "trùng" → không publish.
- Biến thể: publish dòng 83 thành công, chết/lỗi trước dòng 94: transfer sang `DEBITED` nhưng không có lệnh cộng tiền cho Bob. Tiền treo.

**Điểm 3: cộng tiền** (ở phase 2: `src/AccountService/Consumers/CreditRequestedConsumer.cs:67` commit, `:73` publish)
- Y hệt điểm 2: Bob đã được cộng tiền, nhưng `AccountCredited` không bao giờ ra, transfer không bao giờ `COMPLETED`.

**Điểm 4: event cuối** (ở phase 2: `TransferEventHandler.cs:46` UPDATE, `:126` publish)
- Status đã `COMPLETED` trong DB nhưng `transfer.completed` chưa được gửi; message `account.credited` được đọc lại thì thành no-op vì đã ở trạng thái cuối (comment dòng 121-124). Notification không bao giờ nhận được thông báo.

Điểm chung: **commit DB rồi mới publish** nghĩa là "xong DB, chưa kịp báo"; **publish rồi mới commit DB** thì ngược lại (event đã đi mà DB lại rollback: còn tệ hơn vì báo sai sự thật). Không thể tráo thứ tự để vá; không có thứ tự nào của hai thao tác độc lập là an toàn khi crash ở giữa.

Cách phase 3 giải quyết (Transactional Outbox): **chỉ ghi một chỗ là DB**. Event được `INSERT` vào bảng `outbox_messages` cùng transaction với dữ liệu nghiệp vụ (hoặc cùng cả hai hoặc không cái nào), rồi một `BackgroundService` đọc outbox, publish, đánh dấu đã gửi, lặp lại cho tới khi thành công. Khi đó "duplicate" ở nhánh "trùng" (dòng 58 ở phase 2) mới thật sự có nghĩa "đã gửi rồi". Đổi lại: có thể publish trùng, nên consumer phía sau cũng phải idempotent: nên phase 3 gồm cả `processed_messages`.

Thêm một lỗ hổng *chức năng* (không phải dual-write) của phase 2: nếu tài khoản đích không tồn tại hoặc bị khoá, `CreditRequestedConsumer.cs:58-68` (phase 3) chỉ log lỗi và return: transfer ở lại `DEBITED`, tiền Alice đã mất mà không được hoàn. Phase 4 đã thêm `credit-failed` và hoàn tiền (bài 04).

## 3. Vì sao làm như vậy

- **Choreography thay vì gọi HTTP đồng bộ giữa hai service**: nếu Transfer Service gọi thẳng Account Service qua HTTP thì Account sập là Transfer sập, và không có chỗ nào lưu "đang làm dở" nếu chết giữa chừng. Qua Kafka, message nằm sẵn trong log, Account Service sống dậy là đọc tiếp. Cái giá: kết quả không có ngay (nên API trả `202` và client phải poll, `TransferEndpoints.cs:256-258`), và phải xử lý event trùng, lệch thứ tự.
- **202 Accepted thay vì 201/200**: tiền chưa chuyển, chỉ mới bắt đầu. Trả 200 kèm "COMPLETED" là nói dối.
- **Commit sau khi xử lý xong**: đã phân tích ở mục 2.4. Đảo lại là mất tiền.
- **Mỗi topic một loại event + key khác nhau theo mục đích** (xem bảng 2.2): `fromAccountId`/`toAccountId` để có thứ tự theo tài khoản, `transferId` để các event của một transfer cùng partition; nhưng tính đúng vẫn do DB.
- **State machine phủ kín mọi cặp (trạng thái, event)**: thà viết thêm vài dòng `Late/Duplicate` còn hơn để một event hợp lệ nhưng đến muộn làm ném exception và kẹt partition.
- **Chấp nhận dual-write ở phase 2**: để bạn *thấy* vấn đề trước khi học cách sửa. Phase 3 giải thích dễ hơn nhiều khi đã biết chính xác nó chữa cái gì.

## 4. Tự kiểm chứng

Điều kiện: `make up` đã chạy (Kafka, Kafka UI :8080, Postgres, Redis). Mở hai terminal ở thư mục gốc repo:

```bash
dotnet run --project src/AccountService     # http://localhost:5002
dotnet run --project src/TransferService    # http://localhost:5001
```

Lần chạy đầu tự migrate và seed các tài khoản demo. Dưới đây là kết quả chạy thật; các giá trị offset, GUID và thời gian của bạn sẽ khác, hình dạng thì giống.

### 4.1 Số dư ban đầu và gửi một giao dịch

```bash
A=11111111-1111-1111-1111-111111111111   # Alice
B=22222222-2222-2222-2222-222222222222   # Bob
curl -s localhost:5002/api/accounts/$A
curl -s localhost:5002/api/accounts/$B
```
```
{"id":"1111...","ownerName":"Alice","balance":1000.00,"status":"ACTIVE","version":0,...}
{"id":"2222...","ownerName":"Bob","balance":500.00,"status":"ACTIVE","version":0,...}
```

(Nếu bạn đã chuyển tiền trước đó thì số dư khác; chỉ cần để ý số dư *thay đổi bao nhiêu*.)

```bash
curl -si -X POST localhost:5001/api/transfers -H 'Content-Type: application/json' \
  -d "{\"fromAccountId\":\"$A\",\"toAccountId\":\"$B\",\"amount\":25.50}"
```
```
HTTP/1.1 202 Accepted
Location: http://localhost:5001/api/transfers/01a28240-156e-7d45-aaad-7da55cbcc8d7

{"transferId":"01a28240-156e-7d45-aaad-7da55cbcc8d7","status":"PENDING"}
```

Lưu ý: API trả `PENDING` ngay, tiền chưa chuyển. Chờ vài trăm mili-giây rồi poll:

```bash
ID=01a28240-156e-7d45-aaad-7da55cbcc8d7     # thay bằng transferId của bạn
curl -s localhost:5001/api/transfers/$ID
```
```
{"id":"01a28240-...","fromAccountId":"1111...","toAccountId":"2222...","amount":25.50,"status":"COMPLETED","failureReason":null,...}
```

Số dư sau đó: Alice `974.50` (version 1), Bob `525.50` (version 1). Và sổ cái của Alice:

```bash
curl -s localhost:5002/api/accounts/$A/ledger
```
```
[{"id":"faf49e80-...","accountId":"1111...","transferId":"01a28240-...","amount":25.50,"type":"DEBIT","createdAt":"..."}]
```

Đổi `$A` thành `$B` sẽ thấy dòng `CREDIT` tương ứng.

### 4.2 Nhánh lỗi: không đủ tiền

```bash
curl -s -X POST localhost:5001/api/transfers -H 'Content-Type: application/json' \
  -d "{\"fromAccountId\":\"$A\",\"toAccountId\":\"$B\",\"amount\":999999}"
# poll như trên, ra:
# {"id":"...","amount":999999.00,"status":"FAILED","failureReason":"INSUFFICIENT_FUNDS",...}
```

Số dư không đổi, ledger không có thêm dòng. Message đi qua `account.debit-failed` chứ không phải `account.debited`.

### 4.3 Xem từng event trên Kafka bằng CLI

```bash
docker exec tm-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic account.debited --from-beginning --timeout-ms 4000 \
  --property print.key=true --property print.partition=true --property print.offset=true --property print.headers=true
```

Lọc theo `transferId` của bạn bằng `| grep $ID`. Output thật của một transfer đi qua 5 topic (rút gọn payload):

```
transfer.requested         Partition:0 Offset:4 eventType:TransferRequested  key=1111... (fromAccountId)  {"eventType":"TransferRequested", ..., "correlationId":"01a28240-...", "amount":25.50}
account.debited            Partition:2 Offset:4 eventType:AccountDebited     key=01a28240-... (transferId)
account.credit-requested   Partition:2 Offset:2 eventType:CreditRequested    key=2222... (toAccountId)
account.credited           Partition:2 Offset:2 eventType:AccountCredited    key=01a28240-... (transferId)
transfer.completed         Partition:2 Offset:4 eventType:TransferCompleted  key=01a28240-... (transferId)
```

Kiểm tra: key của `transfer.requested` là Alice, key của `account.credit-requested` là Bob, còn lại là transferId. Header `eventType` luôn có (`KafkaEventPublisher.cs:64`).

### 4.4 Xem consumer group và lag

```bash
docker exec tm-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group account-service.transfer-requested
docker exec tm-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group transfer-service.account-debited
```
```
GROUP           TOPIC                    PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID
account-service transfer.requested       0          6               6               0    account-service-a21ed998-...
account-service transfer.requested       1          1               1               0    account-service-a21ed998-...
account-service account.credit-requested 2          3               3               0    account-service-654c51f3-...
transfer-service account.debited         2          5               5               0    transfer-service-dd96b044-...
transfer-service account.credited        ...                                              transfer-service-ed9b4ef5-...
```

Hai điều cần thấy: (1) hai group, hai bộ offset độc lập; (2) cùng một group nhưng mỗi topic một `CONSUMER-ID` khác (vì mỗi worker một consumer). `LAG = 0` nghĩa là đã xử lý hết và đã commit hết. Trên Kafka UI (http://localhost:8080): **Consumers** → chọn group → xem lag từng partition; **Topics** → `account.debited` → **Messages** để xem key, header, payload.

### 4.5 Xem event tới lệch thứ tự: log của Transfer Service

Trong lần chạy ở trên, log Transfer Service in ra (đã cắt bớt):

```
Transfer 01a28240-... accepted: 1111... -> 2222..., 25.50
Transfer 01a28240-... changed concurrently while applying AccountDebited, re-evaluating
Transfer 01a28240-...: PENDING -> COMPLETED on AccountCredited
AccountDebited for transfer 01a28240-... in status COMPLETED: no-op (Late)
Published TransferCompleted for transfer 01a28240-...
```

Đây chính là mục 2.5 và 2.6 chạy thật: consumer `account.debited` và `account.credited` chạy song song. `AccountCredited` thắng cuộc đua, đưa transfer `PENDING → COMPLETED` thẳng; `AccountDebited` đã đọc trạng thái cũ (`PENDING`) nhưng `UPDATE` ... `WHERE status IN (PENDING)` trúng 0 dòng, nên đọc lại, thấy `COMPLETED`, coi là `Late` và no-op. Offset của nó vẫn được commit. Không phải lần chạy nào cũng thấy cuộc đua này (nó phụ thuộc vào thời điểm); hãy bắn nhiều transfer liên tiếp để thấy các biến thể.

## 5. Bài tập

**Bài 1 – Hai instance Account Service.** Chạy instance thứ hai trên cổng khác (`dotnet run --project src/AccountService --urls http://localhost:5012`). Quan sát log `partitions assigned` / `revoked` của cả hai instance và chạy lại lệnh `--describe --group account-service.transfer-requested`.
- Gợi ý: chú ý instance đầu tiên được giao `[0, 1, 2]`, instance thứ hai vào thì chuyện gì xảy ra với số partition của instance đầu? Hãy bắn 10 transfer từ Alice và 10 từ Bob rồi xem instance nào log "Debited" cho tài khoản nào. Vì sao cùng một tài khoản luôn do cùng một instance trừ tiền? Tắt (Ctrl+C) một instance thì sao, và tắt bằng `kill -9` thì khác gì?

**Bài 2 – Tự tay làm lỗi để xem retry.** Tạm thêm `throw new InvalidOperationException("boom");` vào đầu `TransferRequestedHandler.HandleAsync` (`src/AccountService/Consumers/TransferRequestedHandler.cs`), chạy lại Account Service rồi gửi một transfer.
- Gợi ý: đọc log để thấy `attempt 1/3, 2/3` với khoảng chờ 1s → 2s, rồi message được chuyển sang `transfer.requested.retry` (từ phase 4 không còn retry vô hạn như phase 2/3; xem [bài 04](04-saga-compensation-retry-dlq.md)). Bỏ dòng `throw` đi (hot reload hoặc restart) và xem message có được xử lý tiếp không. Offset gốc đã được commit chưa (xem `LAG` trong `--describe`)? Trong lúc đang retry tại chỗ, gửi thêm một transfer thuộc partition khác: nó có bị chặn không? (Đọc `Task.Delay` trong `KafkaConsumerWorker.HandleFailureAsync` rồi dự đoán trước khi thử.)

**Bài 3 – Tái hiện dual-write.** Bài này làm trên code phase 2: `git checkout a85aa0c` (hoặc `git worktree add ../tm-phase2 a85aa0c`), rồi trong `TransferRequestedConsumer.cs` chèn `await Task.Delay(15000, ct);` ngay trước `PublishAsync` đầu tiên (sau `tx.CommitAsync`). Trên code hiện tại hãy làm bài 1 của bài 03 thay thế. Gửi một transfer, và trong khoảng 15 giây đó, `kill -9` tiến trình Account Service. Khởi động lại.
- Gợi ý: trước khi chạy hãy tự dự đoán: ledger của Alice có dòng `DEBIT` không? Số dư Alice? Trạng thái transfer sau 1 phút? Log Account Service khi khởi động lại in ra nhánh nào (đọc nhánh "trùng" ở code phase 2)? Sau đó đối chiếu với mục 2.7 điểm 2. Bonus: tắt hẳn Kafka (`docker stop tm-kafka`) rồi gọi `POST /api/transfers`, xem API trả gì và trạng thái transfer là gì; rồi bật lại Kafka (`docker start tm-kafka`) và hỏi: nếu timeout đó thực ra đã đẩy được message đi, điều gì sẽ xảy ra? (Comment trong `TransferEndpoints.cs` phase 2 gợi ý; trên code hiện tại API trả 202, xem bài 03 mục 4.1.)

Bài 3 cố ý làm hỏng dữ liệu demo (Alice mất tiền mà Bob không được cộng): chạy `make reset && make up` (xoá sạch dữ liệu và tạo lại topic) rồi chạy lại hai service để về trạng thái sạch; tài khoản demo được seed lại khi Account Service khởi động.
