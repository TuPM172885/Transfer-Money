# ADR 0004 – Compensation, retry topic và Dead Letter Queue

- Trạng thái: Đã chấp nhận (giai đoạn 4)
- Ngày: 2026-12-17
- Liên quan: ADR 0001 (mục 1, 3, 5, 6), ADR 0002 (mục 2, 3), ADR 0003 (mục 3), `docs/PLAN.md` mục 3, 4, 9, 10
- Code: `src/Shared/Contracts/Topics.cs` (`Topics`, `MessageHeaders`), `src/Shared/Contracts/PoisonMessageException.cs`, `src/Shared/Kafka/KafkaConsumerWorker.cs`

## Bối cảnh

Sau giai đoạn 3, `KafkaConsumerWorker` xử lý lỗi theo hai cách đều chưa ổn:

- **Handler ném exception** → seek lại và retry **mãi mãi** (1 s, 2 s, 5 s...). Một message lỗi vĩnh viễn (bug, dữ liệu lạ) chặn cả partition, và trong lúc `Task.Delay` thì chặn cả consumer (mọi partition của topic đó).
- **Không deserialize được** → log rồi commit, tức là **vứt** message. Không ai xem lại được.

Ngoài ra nhánh credit thất bại (`CreditRequestedConsumer`, tài khoản đích không tồn tại hoặc không `ACTIVE`) mới chỉ log: tiền đã bị trừ ở nguồn nhưng không được hoàn, transfer kẹt `DEBITED`.

## Quyết định

### 1. Compensation (đã thiết kế ở ADR 0001 mục 5, giờ làm thật)

**`CreditRequestedConsumer`**, khi `UPDATE` cộng tiền trả về 0 dòng (đích không tồn tại / không `ACTIVE`), trong **cùng transaction** với dòng inbox:

- outbox `AccountCreditFailed` (key = `transferId`; `AccountId` = đích, `FromAccountId`, `Amount`, `Reason`);
- outbox `RefundRequested` (key = `fromAccountId`; `AccountId` = nguồn, `Amount`, `Reason` giống trên).

`Reason` dùng chung giá trị với `AccountDebitFailed` (`ACCOUNT_NOT_FOUND`, `ACCOUNT_NOT_ACTIVE`), đọc lại tài khoản để biết lý do như nhánh debit.

**`RefundRequestedConsumer`** (mới, group `account-service.account-refund-requested`), một transaction:

1. inbox (`TryMarkProcessedAsync`), trùng thì bỏ qua;
2. `UPDATE accounts SET balance = balance + @a ... WHERE id = @id` — **không kiểm tra `status`** (ADR 0002 mục 2): tiền phải về lại nguồn kể cả khi nguồn vừa bị khoá. 0 dòng (tài khoản bị xoá – không có ở MVP) là lỗi bất thường: ném exception → retry → DLQ;
3. ledger `REFUND` (unique `(transfer_id, REFUND)` chặn hoàn hai lần; vi phạm thì xử lý như ADR 0002 mục 3: rollback, coi là trùng, commit offset);
4. outbox `AccountRefunded` (key = `transferId`, `Reason` chép từ `RefundRequested`);
5. commit, rồi xoá cache số dư của tài khoản nguồn (PLAN mục 6).

Transfer Service đã có sẵn bảng trạng thái cho `credit-failed` → `REFUNDING` và `refunded` → `FAILED` (ADR 0001 mục 6), không đổi.

### 2. Quy ước topic retry/DLQ cho **mọi** topic được consume

Mỗi topic domain `<t>` được consume có thêm `<t>.retry` và `<t>.dlq`, **1 partition**, giữ key gốc. Danh sách: `Topics.WithRetryAndDlq`; tên lấy bằng `Topics.RetryOf(t)` / `Topics.DlqOf(t)` (ném lỗi nếu `t` không có retry/DLQ), tất cả đều có trong `Topics.All` để script tạo topic.

Gồm 10 topic domain → 20 topic: `transfer.requested`, `account.credit-requested`, `account.refund-requested`, `account.debited`, `account.debit-failed`, `account.credited`, `account.credit-failed`, `account.refunded`, `transfer.completed`, `transfer.failed` (hai topic cuối dành cho Notification Service ở giai đoạn 5). `demo.hello` không có.

Vì sao 1 partition: lưu lượng nhỏ, dễ xem trên Kafka UI, và retry consumer chỉ cần chờ trên một partition. Vì sao một topic retry cho mỗi topic gốc (không phải một topic retry chung): mỗi retry topic chỉ chứa một loại event (giữ quy tắc ADR 0001 mục 1), và retry consumer dùng lại đúng handler của topic gốc.

### 3. Header trên bản sao retry/DLQ

Bản sao giữ **nguyên byte value, key và mọi header gốc** (kể cả `eventType`), rồi thêm/ghi đè các header sau (hằng số trong `MessageHeaders`, giá trị là chuỗi UTF-8, số viết bằng chữ số thường):

| Header | Giá trị | Ghi khi |
|---|---|---|
| `x-original-topic` | topic gốc, ví dụ `transfer.requested` | lần đầu rời topic gốc, không đổi sau đó |
| `x-original-partition` | partition trên topic gốc | như trên |
| `x-original-offset` | offset trên topic gốc | như trên |
| `x-consumer-group` | group của consumer **chính**, ví dụ `account-service.transfer-requested` | như trên |
| `x-retry-count` | vòng retry: 1, 2, 3; trên DLQ = số vòng retry đã chạy; 0 nếu là poison ngay trên topic gốc (poison phát hiện trong retry worker giữ nguyên số vòng hiện tại) | mỗi lần copy |
| `x-retry-not-before` | unix ms, không được xử lý trước thời điểm này | mỗi lần copy sang `.retry` |
| `x-error` | message của exception cuối, cắt còn 1000 ký tự | mỗi lần copy |
| `x-error-type` | tên đầy đủ của kiểu exception | mỗi lần copy |

Kafka cho phép header trùng key, nên trước khi thêm phải `Headers.Remove(key)`.

### 4. Chính sách của worker

Áp dụng cho mọi `KafkaConsumerWorker`:

**Trên topic gốc** (group `<service>.<topic>`, như hiện tại):

1. Deserialize lỗi (`JsonException`, `UnknownEventTypeException`) hoặc handler ném `PoisonMessageException` → **thẳng `.dlq`** (`x-retry-count = 0` nếu xảy ra trên topic gốc; nếu xảy ra ở retry worker thì giữ số vòng hiện tại). Với lỗi từ handler, chỉ `PoisonMessageException` là poison; `JsonException` khác được retry bình thường, rồi commit offset. Retry không bao giờ sửa được loại lỗi này.
2. Handler ném exception khác → **retry tại chỗ**: seek lại + backoff (1 s, 2 s), tối đa **3 lần thử** tổng cộng.
3. Vẫn lỗi → produce bản sao lên `<topic>.retry` với `x-retry-count = 1`, `x-retry-not-before = now + 5 s`, rồi **commit offset gốc**. Partition gốc chạy tiếp, không còn bị một message chặn mãi.
4. `OperationCanceledException` lúc tắt host → không commit, không copy (như hiện tại).

**Trên retry topic** (worker thứ hai cho mỗi topic, cùng handler, group `<service>.<topic>-retry`, tức `ConsumerGroupNames.For(service, Topics.RetryOf(topic))`, ví dụ `account-service.transfer-requested-retry`):

1. Đọc `x-retry-not-before`. Chưa tới giờ → `Pause` partition, `Seek` về đúng offset đó, hẹn `Resume` lúc tới giờ; trong lúc chờ vẫn gọi `Consume()` (trả về rỗng vì partition đang pause) để còn là thành viên của group và nhận rebalance. **Không** busy-loop, **không** `Task.Delay` dài chặn vòng consume. Header thiếu/không parse được → xử lý ngay.
2. Tới giờ → gọi handler **một lần** (không retry tại chỗ).
3. Thành công → commit.
4. Lỗi, `x-retry-count = n`:
   - `n < 3` → produce lại lên `<topic>.retry` với `n + 1`, not-before = now + delay(`n + 1`), commit.
   - `n = 3` → produce lên `<topic>.dlq` (`x-retry-count = 3`, `x-error`), commit.
   - Poison (như trên) → `.dlq` ngay.

Delay theo vòng: vòng 1 = **5 s**, vòng 2 = **30 s**, vòng 3 = **2 phút**. Tổng cộng một message được thử 3 (tại chỗ) + 3 (retry) = 6 lần, trong khoảng ~2,5 phút, rồi mới vào DLQ.

**Produce sang retry/DLQ là gửi trực tiếp** bằng producer (`Acks=All`, idempotent), **không qua outbox**: đây là bản sao byte của message đã có, không phải event domain mới (ADR 0003 mục 1 đã để ngỏ ngoại lệ này). Thứ tự bắt buộc: **đợi broker ack bản sao, rồi mới commit offset**. Produce lỗi → không commit, seek lại, coi như một lần thử thất bại nữa. Chết giữa ack và commit → message được đọc lại và có thể bị copy **hai lần** vào retry/DLQ (at-least-once). Vô hại: lần xử lý thứ hai bị inbox chặn (mục 5); trong DLQ thì người vận hành thấy hai bản cùng `eventId`.

### 5. Tương tác với inbox (`processed_messages`)

- Message lỗi **không** được đánh dấu đã xử lý: exception làm rollback cả transaction, kể cả dòng inbox (ADR 0003 mục 3). Vì vậy xử lý lại từ retry topic (hoặc replay từ DLQ) chạy như lần đầu.
- **Retry consumer ghi inbox bằng group của consumer chính** (`x-consumer-group`, cũng chính là `GroupId` của worker gốc), **không** bằng group Kafka `...-retry` của nó. Nếu dùng tên khác thì một message đã xử lý xong ở topic gốc mà lỡ lọt vào retry (copy trùng, mục 4) sẽ trông như message mới và bị xử lý hai lần. Cùng tên → inbox thấy trùng → bỏ qua, commit.
- Handler không cần biết mình đang chạy trên topic gốc hay retry topic: `GroupId` mà handler truyền cho `IInbox` luôn là group chính.

### 6. Đánh đổi: retry topic làm mất thứ tự theo key

Đưa một message sang `.retry` nghĩa là **bỏ thứ tự theo key cho message đó**: các message sau cùng key trên topic gốc được xử lý trước nó. Ví dụ hai lệnh trừ T1, T2 của tài khoản A: T1 lỗi tạm thời và sang retry, T2 trừ trước; nếu số dư chỉ đủ một lệnh thì T2 thành công còn T1 bị `INSUFFICIENT_FUNDS`, ngược với thứ tự gửi.

Tính **đúng** vẫn giữ, vì nó chưa bao giờ dựa vào thứ tự:

- số dư: `UPDATE` có điều kiện + `CHECK (balance >= 0)` + unique ledger (ADR 0002);
- trạng thái transfer: `UPDATE ... WHERE status IN (...)` và trạng thái cuối hấp thụ, chịu được mọi thứ tự tới (ADR 0001 mục 6);
- trùng lặp: inbox.

Chỉ "thứ tự công bằng" giữa các lệnh của cùng một tài khoản là mất, và chỉ với message đã gặp lỗi. Đây là đánh đổi có chủ ý: thà mất thứ tự cho một message lỗi còn hơn chặn cả partition (mọi tài khoản cùng partition) vô thời hạn.

Một đánh đổi nữa: **head-of-line trong retry topic**. Mỗi retry topic chỉ có 1 partition và message được xử lý theo offset, nên một message đang chờ 2 phút (vòng 3) làm các message phía sau chờ theo, kể cả những message chỉ cần chờ 5 s. Chấp nhận ở MVP (lưu lượng lỗi nhỏ, chỉ làm trễ chứ không sai). Cách làm "chuẩn" hơn là một topic cho mỗi mức delay (`<t>.retry-5s`, `<t>.retry-30s`, `<t>.retry-2m`) để mỗi topic có delay bằng nhau và thứ tự offset trùng với thứ tự hết hạn; ngoài phạm vi.

### 7. DLQ và replay

- DLQ là nơi dừng: **không có consumer tự động**. Người vận hành xem trên Kafka UI (value nguyên byte + header `x-error`, `x-error-type`, `x-original-*`).
- **Replay** (công cụ dòng lệnh, giai đoạn 4 hoặc 6): đọc `<t>.dlq`, với mỗi message produce lại **đúng byte value, key và header `eventType`** lên topic gốc (`x-original-topic`), bỏ các header `x-*`. `eventId` không đổi, nên nếu message thực ra đã được xử lý (ví dụ bản copy trùng) thì inbox bỏ qua; nếu chưa thì được xử lý như mới. Chỉ replay **sau khi đã sửa nguyên nhân** (bug, dữ liệu); replay một poison message JSON hỏng sẽ chỉ đưa nó quay lại DLQ.
- Công cụ replay dùng group riêng (ví dụ `ops.dlq-replay`) và commit offset sau khi gửi, để không replay một message hai lần (nếu có hai lần thì inbox vẫn chặn).

## Hệ quả

- `Topics` có thêm 18 topic (20 retry/DLQ, trong đó 2 của `transfer.requested` đã có), `Topics.WithRetryAndDlq`, `Topics.RetryOf/DlqOf`; `MessageHeaders` có thêm `x-original-partition`, `x-original-offset`, `x-consumer-group`, `x-retry-not-before`, `x-error-type`; thêm `PoisonMessageException`.
- `scripts/create-topics.sh` phải tạo đủ các topic trong `Topics.All` (test `CreateTopicsScriptTests` kiểm tra); `TopicsTests.Expected` cần thêm các topic mới.
- `KafkaConsumerWorker` cần một producer thô (`IRawKafkaProducer`) để copy byte, và một chế độ "retry consumer" (hoặc một lớp con) dùng chung handler. Mỗi consumer đăng ký trong `Program.cs` sinh ra hai consumer Kafka (gốc + retry), tức hai group.
- Các `TODO phase 4` trong `CreditRequestedConsumer` được thay: message không hợp lệ → `PoisonMessageException` (DLQ) thay vì commit và bỏ; credit thất bại → `AccountCreditFailed` + `RefundRequested`.
- Thí nghiệm 5 (PLAN mục 10) có kỳ vọng rõ: JSON hỏng vào thẳng DLQ; thêm thí nghiệm lỗi tạm thời đi qua retry rồi thành công, và lỗi vĩnh viễn đi hết 3 vòng rồi vào DLQ.
- Thông báo trùng ở Notification Service (không có inbox, ADR 0003 vấn đề mở 8) có thể tăng chút do copy trùng vào retry; vẫn chấp nhận được.

## Câu hỏi mở

1. **Ngưỡng và delay có nên cấu hình được không?** Hiện là hằng số (3 lần tại chỗ; 5 s / 30 s / 2 phút; 3 vòng). Đề xuất: để `virtual`/options trong worker để thí nghiệm có thể rút ngắn (ví dụ 1 s / 2 s / 3 s).
2. **Phân loại lỗi tạm thời vs vĩnh viễn.** Ngoài poison, mọi exception đều đi đường retry. Lỗi chắc chắn tạm thời (DB rớt kéo dài vài phút) sẽ đốt hết 3 vòng và vào DLQ dù message không có vấn đề; khi đó replay sau khi DB lên lại là cách xử lý. Có thể sau này cho lỗi hạ tầng retry tại chỗ lâu hơn.
3. **Outbox head-of-line** (ADR 0003 vấn đề mở 2) vẫn chưa xử lý: DLQ ở đây là cho phía consume, không phải cho dòng outbox gửi không được.

### Bổ sung: retry topic dùng chung giữa nhiều consumer group

Retry/DLQ topic đặt theo topic **gốc** (`<t>.retry`), nhưng nhiều service cùng consume một topic gốc (ví dụ `account.debited`: transfer-service và notification-service). Vì vậy worker retry của mỗi group đọc **mọi** copy trong `<t>.retry`, kể cả copy do group khác tạo ra. Quy tắc: worker so `x-consumer-group` với group chính của mình; khác thì commit và bỏ qua (log Debug), để worker của chủ sở hữu xử lý; thiếu header thì coi là của mình và log Warning. Cách thay thế: retry topic riêng cho từng group (`<group>.<t>.retry`), không cần lọc nhưng nhân số topic. Với replay DLQ: message được produce lại lên topic gốc nên **mọi** group nhận lại; chấp nhận được vì mỗi group có inbox riêng, group đã xử lý xong sẽ bỏ qua bản trùng.
