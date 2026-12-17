# Bài 04 – Khi saga thất bại: Compensation, Retry topic và DLQ (Phase 4)

Bài 02 dựng happy path, bài 03 làm cho nó không mất/không trùng. Bài này trả lời câu hỏi còn lại: **điều gì xảy ra khi một bước không thành công?** Có ba loại "không thành công" rất khác nhau, và mỗi loại đi một đường riêng. Đọc kèm [ADR 0004](../adr/0004-retry-and-dlq.md).

> Số dòng bên dưới là của nhánh `phase-4-saga-failures`. Code có thể dịch chuyển vài dòng khi sửa tiếp; hãy tìm theo tên hàm nếu lệch.

## 1. Đã làm gì

- **Compensation (hoàn tiền)**: khi cộng tiền vào tài khoản đích thất bại, `CreditRequestedHandler` phát `AccountCreditFailed` + `RefundRequested` (cùng transaction, qua outbox); `RefundRequestedHandler` trả tiền về nguồn và phát `AccountRefunded`; Transfer Service đưa transfer tới `FAILED`.
- **Retry topic + DLQ cho mọi topic được consume**: mỗi `<t>` có `<t>.retry` và `<t>.dlq` (1 partition). Message lỗi đi: thử tại chỗ vài lần → vài vòng trên `.retry` → `.dlq`. Message "độc" (poison) đi thẳng vào `.dlq`.
- **Tách consumer thành 3 lớp** (đổi tên so với phase 2/3):
  - `KafkaWorkerBase<TEvent>` (`src/Shared/Kafka/KafkaWorkerBase.cs`): vòng lặp consume, deserialize, một DI scope mỗi message, copy sang `.retry`/`.dlq`, commit, seek.
  - `KafkaConsumerWorker<TEvent>` (`KafkaConsumerWorker.cs`): chính sách lỗi cho **topic gốc**.
  - `KafkaRetryWorker<TEvent>` (`KafkaRetryWorker.cs`): chính sách cho **topic `.retry`** (chờ `not-before`, tối đa N vòng).
  - Logic nghiệp vụ nằm trong `IKafkaHandler<TEvent>` (`IKafkaHandler.cs`), tức `TransferRequestedHandler`, `CreditRequestedHandler`, `RefundRequestedHandler` (trước đây là `*Consumer`). Cùng một handler chạy cho cả hai worker.
- **Công cụ `tools/DlqReplay`**: xem và replay DLQ.
- **Cờ thí nghiệm** `Experiments__FailCreditForAccountId` (`src/AccountService/Experiments/ExperimentOptions.cs`) để cố tình làm lỗi, và delay retry cấu hình được (`KafkaRetryOptions`).

## 2. Khái niệm Kafka (và saga)

### 2.1 Compensation: saga không có rollback, chỉ có "việc ngược lại"

Saga không có transaction chung. Bước 1 (trừ tiền Alice) đã commit ở `account_db` và không thể "rollback" khi bước 2 (cộng tiền Dave) thất bại. Thay vào đó ta làm một bước **bù** (compensating action): cộng lại tiền cho Alice.

```
PENDING -> DEBITED -> (credit thất bại) -> REFUNDING -> FAILED
```

Luồng event khi Alice chuyển cho Dave (đang `LOCKED`):

```
transfer.requested -> [debit Alice] -> account.debited + account.credit-requested
account.credit-requested -> [credit Dave: 0 dòng] -> account.credit-failed (key = transferId)
                                                  +  account.refund-requested (key = fromAccountId = Alice)
account.refund-requested -> [refund Alice] -> account.refunded -> transfer FAILED
```

- Hai event `credit-failed` và `refund-requested` được `outbox.Add` **trong cùng transaction** với dòng inbox (`CreditRequestedHandler.cs`, hàm `CommitCreditFailedAsync` dòng 121): hoặc cả hai được gửi, hoặc không cái nào. Đây chính là lý do bài 03 cần outbox: nếu chỉ gửi một trong hai, tiền hoặc kẹt, hoặc transfer báo thất bại mà không ai hoàn tiền.
- **Vì sao `refund-requested` có key = `fromAccountId`** còn `credit-failed` có key = `transferId`: refund đụng vào số dư của Alice nên các refund của cùng tài khoản nên đi cùng partition; còn Transfer Service chỉ cần các event của cùng transfer ở cùng partition.

### 2.2 Vì sao refund KHÔNG kiểm tra `status`

`RefundRequestedHandler.cs:47` gọi `db.RefundAsync(...)` (`BalanceCommands.cs:67`). Khác với trừ tiền và cộng tiền (`UPDATE ... WHERE status = 'ACTIVE'`), refund chỉ `UPDATE accounts SET balance = balance + @a WHERE id = @id`.

Lý do: giả sử Alice vừa bị khoá giữa lúc transfer đang chạy. Nếu refund cũng đòi `ACTIVE`, tiền của Alice đã bị trừ mà **không bao giờ được trả lại**, transfer kẹt `REFUNDING`. Khoá tài khoản nghĩa là "không được rút/chuyển thêm", không có nghĩa "tiền đã mất". Quy tắc chung của bước bù: **nó phải thành công trong mọi trạng thái hợp lý**, vì không còn bước nào bù cho bước bù.

Chống hoàn hai lần vẫn có: unique `ledger_entries(transfer_id, type)` (dòng `REFUND`) và inbox. Nếu `UPDATE` trả 0 dòng (tài khoản không tồn tại, điều không thể xảy ra ở MVP vì không có xoá tài khoản), handler ném `InvalidOperationException` (dòng 49) để message đi qua retry và dừng ở DLQ cho người xem, thay vì lặng lẽ bỏ qua.

### 2.3 State machine và event "lệch thứ tự" cho đường refund

`TransferStateMachine.cs` (`AccountCreditFailed` ở dòng 94, `AccountRefunded` ở dòng 104). Năm event kết quả nằm ở **năm topic khác nhau**, mà Kafka chỉ đảm bảo thứ tự trong một partition của một topic (bài 02 mục 2.5), nên `account.refunded` hoàn toàn có thể được Transfer Service đọc **trước** `account.credit-failed` hoặc thậm chí trước `account.debited`:

| Trạng thái hiện tại | Nhận `AccountCreditFailed` | Nhận `AccountRefunded` |
|---|---|---|
| `PENDING` / `DEBITED` | -> `REFUNDING` (ghi `failureReason`) | -> `FAILED` (lý do lấy từ chính event, phát `TransferFailed`) |
| `REFUNDING` | trùng, bỏ qua | -> `FAILED` |
| `FAILED` | "late": bỏ qua (refunded đã tới trước) | trùng, bỏ qua |
| `COMPLETED` | không thể xảy ra | không thể xảy ra |

Hai chi tiết đáng nhớ:

- `AccountRefunded` **mang theo `Reason`** (chép từ `RefundRequested`), để nếu nó tới trước `credit-failed` thì transfer vẫn kết thúc `FAILED` với đúng lý do.
- `FAILED` là trạng thái hấp thụ: `credit-failed` đến muộn sau khi đã `FAILED` không kéo transfer ngược về `REFUNDING`. Đường đi `DEBITED -> REFUNDING -> FAILED` là đường "thường", còn `DEBITED -> FAILED` (hoặc `PENDING -> FAILED`) là đường "event lệch thứ tự"; cả hai đều đúng.

### 2.4 Phân loại lỗi: tạm thời, vĩnh viễn, poison

Cùng là "handler không xong" nhưng cách xử lý đúng khác hẳn nhau:

| Loại | Ví dụ | Retry có giúp không? | Đi đâu |
|---|---|---|---|
| **Lỗi nghiệp vụ (business)** | tài khoản đích bị khoá, không đủ tiền | Không, nhưng đây là kết quả hợp lệ | **Không phải lỗi**: handler xử lý bình thường và phát event `...-failed` (compensation). Offset được commit |
| **Lỗi tạm thời (transient)** | Postgres rớt 2 giây, deadlock, timeout | Có, sau một lúc | thử tại chỗ -> `.retry` (nhiều vòng, có delay) -> thành công |
| **Lỗi vĩnh viễn (permanent)** | bug trong handler, dữ liệu làm code ném exception | Không (cho tới khi sửa code/dữ liệu) | đi hết các vòng retry rồi vào `.dlq`; sửa xong thì **replay** |
| **Poison message** | JSON hỏng, `eventType` lạ, số tiền âm (`PoisonMessageException`) | Không bao giờ | **thẳng `.dlq`**, `x-retry-count = 0`, không phí các vòng retry |

Điểm quan trọng nhất: worker **không biết** một exception là tạm thời hay vĩnh viễn. Nó chỉ phân biệt được poison (`IsPoison`, `KafkaWorkerBase.cs:67`: `JsonException`, `UnknownEventTypeException`, `PoisonMessageException`) và "mọi thứ khác". "Mọi thứ khác" cứ retry; nếu lỗi biến mất thì tốt, nếu không thì sau vài vòng vào DLQ. Vì vậy một lỗi *tạm thời kéo dài* (DB sập 10 phút) cũng có thể đốt hết các vòng và vào DLQ: replay sau khi DB lên lại là cách xử lý (ADR 0004 câu hỏi mở 2).

Lỗi nghiệp vụ (tài khoản bị khoá) **không được ném exception**. Nếu `CreditRequestedHandler` ném khi gặp `LOCKED` thì Alice sẽ mất tiền qua DLQ thay vì được hoàn tự động. Nguyên tắc: *exception dành cho điều bất thường, kết quả nghiệp vụ dành cho event*.

### 2.5 Retry không chặn (non-blocking retry topic) và retry tại chỗ (blocking)

**Retry tại chỗ (blocking, in-place)**: handler lỗi -> `Seek` lùi về chính message đó -> chờ -> đọc lại. Đây là cách phase 2 làm, ở `KafkaConsumerWorker.HandleFailureAsync` (dòng 110) giờ chỉ còn dùng cho vài lần đầu (`InPlaceAttempts = 3`, chờ 1 s, 2 s, ... `KafkaRetryOptions.GetInPlaceDelay`).

Vì sao không thể chỉ retry tại chỗ mãi: Kafka đọc partition **theo thứ tự offset** và commit là "đã xử lý tới offset N". Nếu message ở offset 100 lỗi mãi, bạn không thể xử lý 101, 102... (commit 102 sẽ ngầm đánh dấu 100 là đã xong). Cả partition **đứng lại sau message 100**: gọi là **head-of-line blocking**. Tệ hơn, `Task.Delay(delay, ct)` ở `KafkaConsumerWorker.cs:124` chặn cả vòng lặp consume, tức **mọi partition của consumer đó** (ví dụ 3 partition `account.credit-requested`), không chỉ partition chứa message lỗi. Nếu chờ quá `max.poll.interval.ms` (mặc định 5 phút) mà không gọi `Consume()`, broker coi consumer đã chết và rebalance. Vì thế retry tại chỗ chỉ để dành cho vài lần ngắn (tổng ~3 s) nhằm che những trục trặc thoáng qua.

**Retry topic (non-blocking)**: sau khi hết lần thử tại chỗ, worker **copy message sang `<topic>.retry`** rồi **commit offset gốc** (`KafkaConsumerWorker.MoveAsync`, dòng 139). Partition gốc chạy tiếp ngay; message lỗi được một worker khác (`KafkaRetryWorker`, group `...-retry`) xử lý sau một khoảng delay (mặc định 5 s, 30 s, 2 phút).

```
account.credit-requested  --(lỗi 3 lần tại chỗ)-->  account.credit-requested.retry  (x-retry-count=1, not-before = now+5s)
                                                      |-- lỗi vòng 1 --> copy lại .retry (count=2, not-before = now+30s)
                                                      |-- lỗi vòng 2 --> copy lại .retry (count=3, not-before = now+2m)
                                                      '-- lỗi vòng 3 --> account.credit-requested.dlq
```

Thứ tự bắt buộc khi copy: **đợi broker ack bản copy, rồi mới commit offset** (`TrySendCopyAsync`, `KafkaWorkerBase.cs:178`, gọi từ `MoveAsync`). Đảo ngược thì crash giữa chừng làm mất message. Làm đúng thì crash giữa chừng chỉ khiến message bị copy hai lần (at-least-once; inbox xử lý nốt phần trùng, mục 2.8).

### 2.6 Chờ `not-before` mà không vi phạm `max.poll.interval.ms`: Pause / Seek / Resume

Retry topic có một yêu cầu: message chưa tới giờ thì **không được xử lý**. Cách ngây thơ: `Task.Delay(2 phút)` trong vòng consume. Nó sai vì: (1) consumer không gọi `Consume()` suốt 2 phút nên dễ chạm `max.poll.interval.ms`; (2) heartbeat/rebalance bị trễ; (3) các message khác (nếu có) phải chờ.

Cách của `KafkaRetryWorker.ProcessAsync` (dòng 90) khi đọc thấy `now < x-retry-not-before`:

1. `consumer.Pause([partition])`: `Consume()` không trả message của partition đó nữa.
2. `consumer.Seek(offset của message)`: lùi con trỏ đọc về đúng message vừa đọc, để sau khi `Resume` nó được trả lại.
3. Ghi lại thời điểm `Resume` trong `_pausedUntil`.

Vòng lặp **vẫn tiếp tục gọi `Consume(timeout ngắn)`** (`ConsumeNext`, dòng 58; timeout tối đa 500 ms): với partition đang pause nó trả `null`, nhưng việc gọi liên tục giữ consumer là thành viên sống của group và vẫn nhận rebalance. Khi tới giờ, `ResumeDuePartitions` (dòng 193) gọi `Resume`, và message được đọc lại, xử lý. Không busy-loop, không ngủ dài. (Cùng ý tưởng với "Seek thay vì vòng while" ở bài 02 mục 2.4.)

### 2.7 Header làm metadata

Kafka message có **header**: các cặp key/value gắn với message mà không đụng vào value. Retry/DLQ dùng header để mang "hồ sơ lỗi" đi cùng message mà **giữ nguyên byte của value**, nên replay lại đúng message gốc (hằng số trong `MessageHeaders`, ADR 0004 mục 3):

| Header | Ý nghĩa |
|---|---|
| `x-original-topic`, `x-original-partition`, `x-original-offset` | message nằm ở đâu trên topic gốc (ghi một lần, `TrySendCopyAsync`, khối `result.Topic == Registration.Topic`) |
| `x-consumer-group` | group của consumer **chính**, dùng làm tên inbox khi xử lý từ retry |
| `x-retry-count` | vòng retry hiện tại (0 trên DLQ nghĩa là poison) |
| `x-retry-not-before` | unix ms: không xử lý trước thời điểm này |
| `x-error`, `x-error-type` | exception cuối cùng |

Header trùng key được phép trong Kafka nên trước khi ghi phải `Remove` rồi mới `Add` (`Set`, `KafkaWorkerBase.cs:237`). Header `eventType` (đặt từ phase 2) được giữ nguyên để deserialize ra đúng kiểu.

### 2.8 DLQ, replay, và vì sao replay an toàn nhờ inbox

DLQ (`<t>.dlq`) là **điểm dừng**: không có consumer tự động. Người vận hành xem trên Kafka UI hoặc `DlqReplay list`, sửa nguyên nhân, rồi `replay`. Công cụ produce lại **đúng byte value + key + `eventType`** lên topic gốc, bỏ các header `x-*` (xem `tools/DlqReplay/README.md`).

An toàn vì **inbox** (bài 03): `eventId` không đổi qua replay. Nếu message thực ra đã xử lý xong (ví dụ bản copy trùng vào DLQ) thì `TryMarkProcessedAsync` trả "trùng" và handler bỏ qua. Nếu chưa xử lý thì chạy như mới. Để chuyện này đúng cả trên retry topic, handler luôn nhận `context.ConsumerGroup` là group **chính** (`KafkaMessageContext`, `IKafkaHandler.cs`), không phải group `...-retry`: nếu hai tên khác nhau, một message đã xử lý ở topic gốc rồi lỡ lọt vào retry sẽ trông như chưa thấy bao giờ và bị trừ/cộng hai lần.

Một message lỗi **không** được đánh dấu inbox: exception rollback cả transaction, kể cả dòng inbox. Vì vậy xử lý lại là xử lý "như lần đầu".

### 2.9 Đánh đổi: rời topic gốc là mất thứ tự theo key

Trên topic gốc, key giữ thứ tự: hai lệnh T1, T2 của Alice cùng partition, xử lý theo thứ tự gửi. Khi T1 lỗi và sang `.retry`, T2 (cùng key) **được xử lý trước T1**. Nếu số dư chỉ đủ cho một trong hai thì T2 thành công và T1 bị `INSUFFICIENT_FUNDS`, ngược thứ tự gửi.

Vì sao hệ thống vẫn **đúng**: tính đúng của nó chưa bao giờ dựa vào thứ tự mà dựa vào ba thứ (ADR 0004 mục 6):

- số dư: `UPDATE ... WHERE balance >= @amount` + `CHECK (balance >= 0)` + unique ledger (ADR 0002);
- trạng thái transfer: `UPDATE ... WHERE status IN (...)` và trạng thái cuối hấp thụ (mục 2.3);
- trùng lặp: inbox.

Cái mất chỉ là "công bằng theo thứ tự gửi", và chỉ với những message đã gặp lỗi. Đổi lại, cả partition không bị một message kẹt chặn. Đây là đánh đổi quen thuộc: **ordering vs availability**. Nếu nghiệp vụ *cần* thứ tự tuyệt đối thì phải chọn blocking retry (và chấp nhận head-of-line blocking) hoặc thiết kế khác.

Một đánh đổi nhỏ khác: mỗi `.retry` chỉ có 1 partition và xử lý theo offset, nên một message đang chờ 2 phút ở vòng 3 làm các message sau nó (kể cả loại chỉ cần chờ 5 s) chờ theo. Cách chuẩn hơn là mỗi mức delay một topic (`.retry-5s`, `.retry-30s`...); ngoài phạm vi MVP.

## 3. Vì sao làm như vậy (tóm tắt)

| Lựa chọn | Nếu làm khác thì |
|---|---|
| Refund không kiểm tra `status` | Tài khoản nguồn bị khoá giữa chừng thì tiền kẹt vĩnh viễn |
| `credit-failed` + `refund-requested` cùng transaction (outbox) | Có thể báo thất bại mà không hoàn tiền, hoặc hoàn mà Transfer Service không biết |
| Lỗi nghiệp vụ là event, không phải exception | Tiền Alice đi qua DLQ thay vì tự hoàn |
| Poison thẳng DLQ | Đốt cả vòng retry vô ích (JSON hỏng không tự lành) |
| Retry tại chỗ ngắn, rồi `.retry` | Retry vô hạn: một message chặn cả partition, và `Task.Delay` chặn mọi partition của consumer |
| Pause/Seek/Resume thay vì `Task.Delay` dài | Dễ vượt `max.poll.interval.ms`, trễ rebalance |
| Copy sang `.retry`/`.dlq` rồi mới commit | Commit trước thì crash là mất message |
| Inbox dùng group chính, không dùng group `-retry` | Xử lý hai lần khi bản copy trùng |
| Chấp nhận mất thứ tự theo key | Chặn cả partition (mọi tài khoản cùng partition) vì một message |

## 4. Tự kiểm chứng

Điều kiện: `make up`; chạy hai service ở hai terminal. Để thấy kết quả nhanh, rút ngắn delay retry cho Account Service. Dưới đây là kết quả chạy thật; GUID, offset, thời gian của bạn sẽ khác. Dữ liệu từ các lần chạy trước (số dư, message cũ trong DLQ) có thể còn đó, nên hãy nhìn **mức thay đổi**; muốn sạch thì `make reset && make up`.

```bash
Kafka__Retry__RetryDelays__0=00:00:02 Kafka__Retry__RetryDelays__1=00:00:03 Kafka__Retry__RetryDelays__2=00:00:04 \
  dotnet run --project src/AccountService      # terminal 1
dotnet run --project src/TransferService       # terminal 2
```

### 4.1 Alice -> Dave (đang `LOCKED`): luồng hoàn tiền

```bash
A=11111111-1111-1111-1111-111111111111; D=44444444-4444-4444-4444-444444444444
curl -s localhost:5002/api/accounts/$A                       # ghi lại balance
curl -s -X POST localhost:5001/api/transfers -H 'Content-Type: application/json' \
  -d "{\"fromAccountId\":\"$A\",\"toAccountId\":\"$D\",\"amount\":40}"
ID=<transferId trả về>
curl -s localhost:5001/api/transfers/$ID                     # lặp lại vài lần sau mỗi giây
curl -s localhost:5002/api/accounts/$A/ledger
```

Kết quả thật: trạng thái đổi `PENDING` -> `REFUNDING` -> `FAILED` trong chưa tới 1 giây, kèm `"failureReason":"ACCOUNT_NOT_ACTIVE"`:

```
{"id":"01a282f3-...","amount":40.00,"status":"REFUNDING","failureReason":"ACCOUNT_NOT_ACTIVE",...}
{"id":"01a282f3-...","amount":40.00,"status":"FAILED","failureReason":"ACCOUNT_NOT_ACTIVE",...}
```

(Bạn có thể thấy ngay `FAILED` mà không qua `REFUNDING` nếu poll chậm, hoặc event lệch thứ tự.) Số dư Alice **trở về đúng giá trị ban đầu** (ví dụ 982.00 trước và sau), nhưng `version` tăng 2 (trừ rồi hoàn). Sổ cái có hai dòng cho cùng `transferId`:

```
{"transferId":"01a282f3-...","amount":40.00,"type":"REFUND",...}
{"transferId":"01a282f3-...","amount":40.00,"type":"DEBIT",...}
```

Log Account Service:

```
[WRN] Credit of 40 to 44444444-... for transfer 01a282f3-... failed (ACCOUNT_NOT_ACTIVE): refund of 11111111-... requested
[INF] Refunded 40 to 11111111-... for transfer 01a282f3-... (ACCOUNT_NOT_ACTIVE)
```

Trên Kafka UI (http://localhost:8080), topic `account.credit-failed`, `account.refund-requested`, `account.refunded` mỗi topic có thêm một message cho transfer này.

### 4.2 Poison message vào thẳng DLQ

Gửi một chuỗi không phải JSON lên `account.credit-requested` bằng console producer (key và value cách nhau bởi `:`):

```bash
echo 'poison-key:this is not json' | docker exec -i tm-kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic account.credit-requested \
  --property parse.key=true --property key.separator=:
```

Log Account Service gần như ngay lập tức (không có "attempt 1/3", không có vòng retry):

```
[ERR] Undeserializable message on account.credit-requested [2] @ 9, key=poison-key: sending to account.credit-requested.dlq
```

Xem DLQ:

```bash
dotnet run --project tools/DlqReplay -- list account.credit-requested
```
```
account.credit-requested.dlq: offsets 0..4 (5 message(s)), group ops.dlq-replay replayed up to offset 3

OFFSET  REPLAYED KEY                                  EVENT TYPE           RETRY ERROR
...
4       no       poison-key                           ?                    0     [JsonReaderException] 'this is not json' is an invalid JSON literal...
```

`RETRY = 0` và `EVENT TYPE = ?` (không có header `eventType`, vì bạn gõ tay) là dấu hiệu của poison. Xem đủ header:

```bash
docker exec tm-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic account.credit-requested.dlq --from-beginning --timeout-ms 5000 \
  --property print.headers=true --property print.key=true --property print.offset=true
```
```
Offset:4  x-original-topic:account.credit-requested,x-original-partition:2,x-original-offset:9,x-consumer-group:account-service.account-credit-requested,x-retry-count:0,x-error:'this is not json' is an invalid JSON literal...,x-error-type:System.Text.Json.JsonReaderException  poison-key  this is not json
```

(Lệnh console consumer kết thúc bằng một dòng `TimeoutException` sau 5 giây: bình thường, do `--timeout-ms`.)

### 4.3 Lỗi vĩnh viễn đi hết các vòng retry, rồi replay

Tắt Account Service, chạy lại **với cờ thí nghiệm**: mọi credit vào Bob đều ném `InvalidOperationException`.

```bash
Kafka__Retry__RetryDelays__0=00:00:02 Kafka__Retry__RetryDelays__1=00:00:03 Kafka__Retry__RetryDelays__2=00:00:04 \
Experiments__FailCreditForAccountId=22222222-2222-2222-2222-222222222222 \
  dotnet run --project src/AccountService
```

Chuyển Alice -> Bob 15. Trong khoảng 12 giây log hiện đúng đường đi của ADR 0004:

```
07:42:42 WRN Handler failed for CreditRequested 7387e8b9-... attempt 1/3; retrying in 00:00:01
07:42:43 WRN Handler failed for CreditRequested 7387e8b9-... attempt 2/3; retrying in 00:00:02
07:42:45 ERR Handler failed ... after 3 attempts: moving to account.credit-requested.retry (round 1 in 00:00:02)
07:42:47 WRN Retry round 1/3 failed ...; round 2 in 00:00:03
07:42:50 WRN Retry round 2/3 failed ...; round 3 in 00:00:04
07:42:54 ERR Last retry round 3 failed ...: sending to account.credit-requested.dlq
```

Transfer kẹt `DEBITED` (tiền Alice đã trừ, Bob chưa nhận). Mở Kafka UI -> topic `account.credit-requested.retry` -> Messages, hoặc dùng CLI, để xem header đổi theo từng vòng:

```bash
docker exec tm-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic account.credit-requested.retry --partition 0 --from-beginning --timeout-ms 4000 \
  --property print.headers=true --property print.offset=true
```
```
Offset:3 eventType:CreditRequested,x-original-topic:account.credit-requested,x-original-partition:2,x-original-offset:10,x-consumer-group:account-service.account-credit-requested,x-retry-count:1,x-retry-not-before:1797493367523,x-error:Experiment: credit to 2222... fails on purpose ...,x-error-type:System.InvalidOperationException  {"eventId":"7387e8b9-...
Offset:4 ...x-retry-count:2,x-retry-not-before:1797493370548,...
Offset:5 ...x-retry-count:3,x-retry-not-before:1797493374569,...
```

Quan sát: `x-original-offset` và `eventId` **không đổi**, `x-retry-count` tăng 1, 2, 3, `x-retry-not-before` (unix ms) lệch nhau đúng bằng các delay 3 s, 4 s. (Offset 0 đến 2 có thể là của các lần chạy trước.)

Giờ "sửa lỗi": tắt Account Service, chạy lại **không có** `Experiments__FailCreditForAccountId`, rồi replay:

```bash
dotnet run --project tools/DlqReplay -- list account.credit-requested
dotnet run --project tools/DlqReplay -- replay account.credit-requested --all
```
```
Replayed account.credit-requested.dlq @ 5 -> account.credit-requested [2] @ 13, key=22222222-..., eventType=CreditRequested
```

Vài giây sau transfer sang `COMPLETED` và số dư Bob tăng 15. Lưu ý: nếu DLQ còn message poison cũ (mục 4.2), `--all` cũng replay chúng, và chúng **quay lại DLQ ngay** (log `Undeserializable message ... sending to ...dlq`), vì replay không sửa được JSON hỏng. Dùng `--offset N` để chỉ replay đúng message mong muốn.

Dọn: Ctrl+C hai service.

## 5. Bài tập

**Bài 1 – Khoá nguồn giữa chừng.** Mục 2.2 nói refund không kiểm tra `status`. Hãy chứng minh. Tạm làm cho transfer Alice -> Dave bị chậm (ví dụ chặn `RefundRequestedHandler` vài giây bằng `await Task.Delay`), trong lúc đó khoá Alice trực tiếp trong DB (`UPDATE accounts SET status='LOCKED' WHERE id=...` trên `account_db`).
- Gợi ý: dự đoán trước: Alice có nhận lại tiền không? Transfer kết thúc ở đâu? Rồi thử thêm `AND status = 'ACTIVE'` vào `RefundAsync` (`BalanceCommands.cs:67`) và xem điều gì xảy ra với message refund (retry? DLQ?) và với transfer.

**Bài 2 – Thấy head-of-line blocking.** Thêm tạm `await Task.Delay(TimeSpan.FromSeconds(20), ct);` ở đầu `CreditRequestedHandler.HandleAsync` rồi gửi 3 transfer liên tiếp tới ba tài khoản khác nhau. Sau đó thử thay bằng `throw` cho một tài khoản và quan sát log `attempt N/3`.
- Gợi ý: trong khi một message đang "ngủ", các message khác cùng consumer có được xử lý không (xem `LAG` bằng `kafka-consumer-groups.sh --describe --group account-service.account-credit-requested`)? Vì sao `Task.Delay` ở `KafkaConsumerWorker.cs:124` chặn cả các partition khác? Nếu `Task.Delay` kéo dài hơn `max.poll.interval.ms` (5 phút) thì điều gì xảy ra với group?

**Bài 3 – Mất thứ tự theo key.** Đặt delay vòng 1 là 20 giây (`Kafka__Retry__RetryDelays__0=00:00:20`), bật cờ `Experiments__FailCreditForAccountId` cho Bob, gửi Alice -> Bob 10 rồi **tắt cờ ngay** (restart) và gửi Alice -> Bob 20. Hãy theo dõi thứ tự hai transfer hoàn tất trong log.
- Gợi ý: transfer nào hoàn tất trước? Hai message có cùng key (`toAccountId` = Bob) và cùng partition trên topic gốc, vậy thứ tự nào đã bị phá và ở bước nào (đọc ADR 0004 mục 6)? Số dư cuối của Alice và Bob có đúng không, và lớp bảo vệ nào (ADR 0002) đảm bảo điều đó?

**Bài 4 (tùy chọn) – Replay hai lần.** Chạy `replay ... --all` hai lần liên tiếp, rồi chạy `replay ... --offset N` cho một message đã xử lý xong.
- Gợi ý: lần hai gửi gì (đọc "Về offset của group `ops.dlq-replay`" trong `tools/DlqReplay/README.md`)? Trường hợp `--offset` replay message đã thành công, vì sao Bob không được cộng tiền hai lần (bảng nào trong `account_db` chặn, khoá chính của nó là gì)?
