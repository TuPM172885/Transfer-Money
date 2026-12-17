# Bài 06 – Bảy thí nghiệm và tổng kết khoá học (Phase 6)

Năm bài đầu xây hệ thống; bài này **bẻ nó ra** để thấy từng cơ chế làm việc thật sự. Mọi số liệu dưới đây lấy từ lần chạy ghi lại trong [`docs/experiments.md`](../experiments.md) (ngày 2026-12-17, Kafka 4.1.1 một broker, Postgres 17, Redis 7), bằng các script trong [`scripts/experiments/`](../../scripts/experiments/README.md). Offset và id sẽ khác ở lần chạy của bạn; **quy luật** thì không.

> Các cờ `Experiments__...` (ví dụ `ConsumerDelayMs`, `UnsafeReadModifyWrite`, `RandomTransferRequestedKey`, `ThrowInDebitForAccountId`) chỉ để thí nghiệm, mặc định tắt (`src/AccountService/Experiments/`, `src/TransferService/Experiments/`).

## 1. Bảng tóm tắt

| # | Thí nghiệm | Khái niệm | Con số then chốt |
|---|---|---|---|
| 10.1 | Thêm instance Account Service | consumer group, rebalance, số partition chặn trên song song | 4 instance / 3 partition: instance thứ 4 có `#PARTITIONS = 0` |
| 10.2 | `kill -9` consumer | at-least-once + inbox | 20 `DEBIT` cho 20 transfer; giao lại 3 message -> 3 dòng "Duplicate", số dư không đổi |
| 10.3 | 100 transfer song song | thứ tự theo key vs đúng đắn nhờ DB | 50 COMPLETED / 50 FAILED, nguồn 0.00, đích 1000.00 |
| 10.3C | Lost update | vì sao cần `UPDATE` có điều kiện | B = 1050.00 thay vì 1000.00; tổng 3050.00 thay vì 3000.00 |
| 10.4 | Tắt Kafka | outbox | 5/5 POST `202`; 5 dòng `sent_at IS NULL`; sau đó 5/5 COMPLETED |
| 10.5 | Poison, retry, DLQ, replay, compensation | phân loại lỗi, retry topic, DLQ | retry cách nhau 5,03 s / 30,05 s / 120,13 s |
| 10.6 | Reset offset | replay + idempotency | lag 889, 880 dòng bị bỏ qua, snapshot DB không đổi |
| 10.7 | Consumer lag | tốc độ xử lý vs tốc độ sinh | lag 59 -> 29 trong 25 s, ~1 message / 0,8 s |

## 2. Từng thí nghiệm

### 10.1 Rebalance và consumer thứ 4 nằm không (`01-rebalance.sh`)

Bật tuần tự 4 instance cùng group `account-service.transfer-requested` (topic có 3 partition). Quan sát bằng `kafka-consumer-groups.sh --describe --group ... --members --verbose`:

| Số instance | Phân công |
|---|---|
| 1 | giữ cả partition 0, 1, 2 |
| 2 | chia 1 + 2 |
| 3 | mỗi instance 1 partition |
| 4 | ba instance 1 partition, **instance thứ 4 `#PARTITIONS = 0`** |

`kill -9` instance thứ 2: sau khoảng 5 giây instance đang rảnh nhận partition của nó, group lại đủ 3 consumer cho 3 partition. Group `...-retry` chỉ có 1 partition nên 3/4 member không có gì để làm.

**Takeaway:** số partition là **trần song song** của một group. Consumer thừa không vô ích: nó là dự phòng nóng (hot standby). Muốn scale hơn 3 consumer thì phải tăng partition từ đầu (bài 00).

### 10.2 Kill consumer giữa chừng (`02-kill-consumer.sh`)

- **Phần 1:** `ConsumerDelayMs=1500`, 20 transfer x 10, `kill -9` sau 4 `DEBIT`. Offset commit của partition 2 đứng ở 4 (end 20, lag 16). Bật lại: 20 COMPLETED, 20 dòng `DEBIT`, nguồn 800.00, đích 200.00.
- **Phần 2 (cửa sổ nguy hiểm "DB đã commit, offset chưa commit"):** dừng service, `--reset-offsets --shift-by -3`, bật lại. Log có đúng **3** dòng `Duplicate TransferRequested ... already processed, skipped`; vẫn 20 dòng `DEBIT`, nguồn vẫn 800.00.

**Takeaway:** commit offset sau DB (at-least-once) nghĩa là *sẽ* có message giao lại; inbox `processed_messages` nằm cùng transaction với số dư và ledger khiến việc xử lý lại vô hại (bài 03). Unique index `ledger_entries(transfer_id, type)` là lớp phòng thủ thứ hai.

**Thành thật:** phần 1 một mình chưa chứng minh được gì về cửa sổ nguy hiểm, vì delay nằm *trước* transaction nên cú kill rơi vào lúc chưa ghi gì (log có 0 dòng "Duplicate"). Phần 2 mô phỏng cửa sổ đó bằng cách lùi offset.

### 10.3 100 transfer song song từ một tài khoản (`03-parallel-base.sh`)

Nguồn 1000, 100 transfer x 20, 25 request đồng thời. Kết quả: 50 COMPLETED, 50 FAILED, nguồn 0.00, đích 1000.00, không âm, ledger khớp số dư. Offset `transfer.requested`: p0 11 -> 111, p1 và p2 giữ nguyên: cả 100 message vào **một** partition vì key = `fromAccountId`.

**Takeaway:** key quyết định *thứ tự* (cùng key, cùng partition, xử lý tuần tự). Số dư *đúng* là nhờ `UPDATE ... WHERE balance >= @amount` nguyên tử cùng `CHECK (balance >= 0)` (`src/AccountService/Data/BalanceCommands.cs`, ADR 0002).

#### Biến thể A: key random (`03a-random-key.sh`)

100 message rải ra 3 partition (+37, +29, +34). Vẫn 50/50, nguồn 0.00, đích 1000.00. Đúng nhờ DB, không nhờ key. Thứ tự giữa các message bị mất, nhưng thứ tự đó cũng chưa bao giờ được đảm bảo giữa các request HTTP song song.

#### Biến thể B: trộn trừ và cộng (`03b-mixed.sh`)

A, B, C mỗi tài khoản 1000; 30 x (A->B), 30 x (B->A), 30 x (C->A). Kết quả: 90/90 COMPLETED, A = 1300.00, B = 1000.00, C = 700.00 (tổng 3000.00), cả ba thỏa `balance = initial + ledger`.

Điểm cần hiểu: lệnh *trừ* của A nằm trên `transfer.requested`, lệnh *cộng* của A nằm trên `account.credit-requested`. **Thứ tự chỉ đảm bảo trong một partition của một topic**; hai topic là hai consumer chạy song song dù key đều là A. Không thể dựa vào key để tránh race giữa trừ và cộng.

#### Biến thể C: lost update (`03c-lost-update.sh`)

Bật `UnsafeReadModifyWrite=true` (đọc số dư, tính trong C#, ghi giá trị tuyệt đối; `UnsafeBalanceCommands.cs`) và `UnsafeDelayMs=20` để mở rộng cửa sổ race. Cùng tải như B nhưng N=40:

- 120/120 COMPLETED (không có lỗi nào hiện ra!).
- **B = 1050.00** trong khi `initial 1000 + ledger 0.00 = 1000.00`: lệch +50.00, tức mất 5 lệnh trừ.
- Tổng số dư 3050.00 thay vì 3000.00: tiền tự sinh ra. A và C đúng lần này; mức lệch khác nhau mỗi lần chạy.

Ledger vẫn ghi đủ nhờ unique index, nên **ledger và số dư không còn khớp**: đó chính là cách phát hiện lỗi. Hai transaction cùng đọc 100, một ghi 90, một ghi 110 và đè lên nhau.

**Takeaway:** Kafka cho bạn thứ tự và at-least-once; nó **không** cho bạn tính đúng của dữ liệu. An toàn số dư đến từ `UPDATE` có điều kiện ở DB.

### 10.4 Tắt Kafka khi gọi API (`04-kafka-down.sh`)

`docker stop tm-kafka`, gửi 5 transfer x 25: cả 5 POST trả `202 Accepted`; 5 transfer `PENDING`; 5 dòng `outbox_messages` có `sent_at IS NULL`. `docker start tm-kafka` (healthy sau ~8 s): 5/5 COMPLETED, không còn outbox chưa gửi, nguồn 875.00, ledger khớp.

**Takeaway:** API chỉ ghi transfer + outbox trong một transaction Postgres, không phụ thuộc Kafka; relay (`src/Shared/Outbox/OutboxPublisher.cs`) gửi bù khi Kafka sống lại (bài 03).

### 10.5 Message lỗi

**(a) Poison (`05a-poison.sh`).** Ba message vào `transfer.requested`: JSON cú pháp sai, JSON thiếu `eventId`, `eventType` lạ. Cả ba vào thẳng `transfer.requested.dlq` với `x-retry-count:0`, không qua `.retry`. Một transfer hợp lệ gửi ngay sau đó COMPLETED sau 1,6 s: poison không chặn partition.

**(b) Lỗi tạm thời (`05b-transient-postgres.sh`).** `docker stop tm-postgres` khi đang xử lý: sau ~13 s (3 lần thử tại chỗ) message sang `transfer.requested.retry` với `x-retry-count:1`, `x-error-type:Npgsql.NpgsqlException`. Bật Postgres lại: COMPLETED, đúng 1 dòng `DEBIT`, service không crash.

**(c) Lỗi vĩnh viễn (`05c-permanent-failure.sh`).** Delay thật. Ba bản copy trên `.retry` với `x-retry-count` 1 -> 2 -> 3; khoảng cách giữa các lần produce đo được **5,03 s, 30,05 s, 120,13 s**; vào `.dlq` sau 162 s kể từ request (khoảng 3 s đầu là các lần thử tại chỗ 1 s + 2 s). Trong lúc đó 6/6 transfer của tài khoản khác COMPLETED trong 6 s. So với retry chặn consumer (bài 04), đây là điểm ăn tiền của retry topic: không head-of-line blocking.

**(d) Replay (`05d-replay.sh`).** `dotnet run --project tools/DlqReplay -- list transfer.requested`, rồi `replay transfer.requested --offset 3`: message về `transfer.requested [0] @ 242`, COMPLETED sau ~4 s, nguồn 400.00. Replay **lần hai** (`@ 243`) vẫn gửi lại được, nhưng log có 1 dòng `Duplicate ... skipped`, ledger vẫn 1 dòng. Inbox, không phải tool, mới là thứ làm replay an toàn.

**(e) Compensation (`05e-compensation.sh`).** Chuyển 120 tới tài khoản `LOCKED`: `PENDING -> DEBITED -> REFUNDING -> FAILED`, `failureReason = ACCOUNT_NOT_ACTIVE`, ledger `DEBIT 120.00` + `REFUND 120.00`, nguồn về 500.00. Không có `ConsumerDelayMs` thì các trạng thái trung gian trôi qua trong vài chục ms và poll có thể bỏ sót.

**Takeaway:** phân loại lỗi trước khi chọn phản ứng: poison -> DLQ ngay; tạm thời -> thử lại; vĩnh viễn -> vài vòng retry rồi DLQ; nghiệp vụ -> bù trừ (compensation).

### 10.6 Reset offset consumer group (`06-reset-offsets.sh`)

Dừng Account Service, reset 3 group về quá khứ, bật lại.

| Giai đoạn | Lag sau reset | Kết quả |
|---|---|---|
| `--to-datetime` (chỉ batch vừa tạo) | 20 | 20 dòng "Duplicate/already processed" |
| `--to-earliest` (toàn bộ lịch sử) | 889 | về 0 sau ~11 s, 880 dòng bỏ qua |

Snapshot trước = sau ở cả hai giai đoạn: `sum(balance)=16050.00 ledger=772 inbox=876 outbox=1266 completed=382 failed=104`. Một tác dụng phụ đã dự đoán: DLQ `transfer.requested.dlq` tăng 4 -> 7, vì 3 message poison của 05a nằm ngay trên topic gốc và bị đưa vào DLQ lần nữa.

**Takeaway:** offset chỉ là con trỏ đọc; log vẫn nguyên. Replay toàn bộ lịch sử là vô hại *chỉ khi* consumer idempotent. Đây là lý do cả khoá học nhấn mạnh inbox.

### 10.7 Consumer lag (`07-consumer-lag.sh`)

`ConsumerDelayMs=800`, 60 transfer từ 60 nguồn cùng lúc. Lag của `account-service.transfer-requested` theo thời gian: 59 (t=+12 s), 53, 47, 40, 35, 29 (t=+37 s), tức giảm ~1 message mỗi 0,8 s. Bỏ delay: lag về 0 trong ~10 s, 60/60 COMPLETED.

**Takeaway:** lag = (tốc độ sinh) - (tốc độ xử lý). Một consumer thread xử lý tuần tự nên throughput ~ 1/thời gian xử lý một message. Muốn giảm lag: xử lý nhanh hơn, hoặc thêm consumer (tới trần số partition, xem 10.1).

## 3. Những chỗ thực tế lệch với kế hoạch

Ghi lại cho trung thực; không cái nào là lỗi production.

1. **Tên exception của poison.** PLAN 10.5 viết `x-error-type = System.Text.Json.JsonException`. Thực tế JSON cú pháp sai cho `System.Text.Json.JsonReaderException` (lớp con của `JsonException`); chỉ ca thiếu `eventId` mới đúng `JsonException`. Ca thứ ba là `UnknownEventTypeException`. Kết luận không đổi: cả ba vào thẳng DLQ.
2. **`outbox_messages.attempts = 0` khi Kafka tắt.** Cột `attempts` không tăng và `last_error` rỗng trong khoảng 5 s quan sát. Nguyên nhân (đã đối chiếu `src/Shared/Outbox/OutboxPublisher.cs` và `KafkaConfigFactory.cs`): relay chỉ ghi `attempts`/`last_error` khi `ProduceAsync` ném lỗi, mà producer chỉ ném sau khi hết delivery timeout (`MessageTimeoutMs = 15 s`); trước đó dòng vẫn bị khoá trong transaction đang mở nên đọc thấy `attempts = 0`. Không ảnh hưởng tính đúng; đừng dùng `attempts` làm tín hiệu "Kafka đang chết".
3. **`kill -9` rebalance nhanh hơn session timeout.** Mong đợi phải chờ hết session timeout, nhưng thực tế ~5 s vì broker thấy socket đóng. Nếu máy chết hẳn hoặc mạng đứt (không đóng socket) thì mới phải chờ `session.timeout.ms`.
4. **10.2 phần 1 không chạm cửa sổ nguy hiểm** (xem trên), nên cần phần 2.
5. **10.3C không lặp lại được chính xác**: mức lệch phụ thuộc thời điểm trùng nhau, nên script tăng tải lên N=40.
6. Kafka UI không xem bằng mắt được trong môi trường chạy thí nghiệm; mọi quan sát lag/assignment dùng `kafka-consumer-groups --describe`.

## 4. Tự kiểm chứng

```bash
make up
cd scripts/experiments
./01-rebalance.sh            # ~2 phút; in PASS/FAIL từng kỳ vọng
./03c-lost-update.sh         # xem lệch số dư (kết quả khác mỗi lần)
./05c-permanent-failure.sh   # ~3 phút; SHORT=1 để rút ngắn delay
./run-all.sh                 # tất cả, ~15 phút
```

Exit code của mỗi script = số kỳ vọng không khớp. Log service ở `scripts/experiments/.logs/`.

## 5. Bài tập

1. Chạy `03c-lost-update.sh` ba lần với `N=10`, `N=40`, `N=80`. Lệch số dư thay đổi thế nào? Vì sao `UnsafeDelayMs=0` làm lỗi hiếm hơn nhưng không biến mất? (Gợi ý: cửa sổ giữa SELECT và UPDATE.)
2. Trong 10.4, bạn thấy `attempts = 0`. Đọc `OutboxPublisher.cs` và tìm xem lỗi gửi được xử lý ở đâu. Bạn sẽ thêm gì để `attempts` phản ánh đúng? (Gợi ý: timeout của delivery vs `Flush`.)
3. Sau `--to-earliest` ở 10.6, DLQ có thêm 3 message poison. Nếu DLQ của bạn có alert, điều này gây báo động giả. Đề xuất cách tránh mà không bỏ tính replay được. (Gợi ý: so sánh với việc đặt retention của topic gốc.)

## 6. Tổng kết cả khoá học

| Bài | Bạn đã học |
|---|---|
| [00 – Hạ tầng](00-ha-tang-kafka.md) | broker, KRaft, listener, topic/partition, vì sao tắt auto-create |
| [01 – Hello Kafka](01-hello-kafka.md) | producer (key, `Acks=All`, idempotence), consumer group, offset, commit thủ công, at-least-once |
| [02 – Happy path](02-happy-path-saga.md) | saga choreography, key từng event, vòng lặp consumer, `UPDATE` có điều kiện, dual-write |
| [03 – Outbox và inbox](03-outbox-idempotency.md) | outbox relay, inbox, exactly-once *effect*, crash ở từng bước |
| [04 – Compensation, retry, DLQ](04-saga-compensation-retry-dlq.md) | hoàn tiền, phân loại lỗi, retry topic, DLQ, replay |
| [05 – Redis và realtime](05-redis-idempotency-realtime.md) | Idempotency-Key, cache-aside, SignalR, retry topic dùng chung |
| 06 – Thí nghiệm (bài này) | thấy từng cơ chế hoạt động và hỏng ra sao khi thiếu nó |

Sợi chỉ xuyên suốt, rút từ chính các số liệu ở trên:

- Kafka giao **at-least-once, thứ tự theo partition**. Mọi thứ còn lại là việc của ứng dụng.
- **Đúng đắn của tiền** nằm ở Postgres (`UPDATE` có điều kiện, `CHECK`, unique ledger), không nằm ở Kafka (10.3C).
- **Idempotency ở mỗi tầng** (producer, inbox, HTTP) là thứ biến "có thể trùng" thành "vô hại" (10.2, 10.5d, 10.6).
- **Outbox** tách API khỏi sức khoẻ của Kafka (10.4); **retry topic + DLQ** tách message xấu khỏi dòng chảy (10.5).
- **Đo, đừng đoán**: partition, lag, offset đều quan sát được bằng CLI (10.1, 10.7).

### Bước tiếp theo (những thứ PLAN §11 để ngoài phạm vi)

- **Schema Registry (Avro/Protobuf):** thay JSON tự quản bằng schema có versioning và kiểm tra tương thích. Thử: thêm một trường bắt buộc vào `TransferRequested` và xem consumer cũ vỡ thế nào trong JSON.
- **Kafka Streams / ksqlDB:** tính toán dạng luồng, ví dụ tổng tiền chuyển theo phút hay phát hiện bất thường. Trong hệ sinh thái .NET có thể thử Streamiz, hoặc ksqlDB cho phần SQL.
- **Cluster nhiều broker:** `replication.factor=3`, `min.insync.replicas=2`, thử tắt một broker và xem `Acks=All` thực sự bảo vệ điều gì (hiện tại một broker nên chưa kiểm chứng được).
- **Kubernetes:** triển khai consumer với autoscaling theo lag (KEDA), để thí nghiệm 10.1 và 10.7 thành tự động.
- **Authentication:** thêm xác thực cho API và ACL/SASL cho Kafka.
- **Đa tiền tệ:** tỷ giá, kiểu tiền, và saga dài hơn.

Nếu chỉ chọn một, hãy chọn **cluster nhiều broker**: nó là chỗ duy nhất mà khoá học này còn "giả vờ" (một broker nên chưa có khái niệm thật sự về replication và leader election).
