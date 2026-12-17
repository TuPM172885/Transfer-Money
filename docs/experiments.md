# Kết quả các thí nghiệm (docs/PLAN.md mục 10)

Chạy ngày 2026-12-17 trên stack local (`make up`: Kafka 4.1.1 một broker, Postgres 17, Redis 7), các service chạy bằng `dotnet run --no-build` từ các script trong `scripts/experiments/` (xem README ở đó). Mỗi lần chạy dùng tài khoản mới nên lặp lại được. Số liệu bên dưới là số **thật** của lần chạy ghi lại; offset/id sẽ khác ở lần chạy sau.

Ghi chú chung:
- Kafka UI (http://localhost:8080) chạy nhưng không xem bằng mắt được trong môi trường này; mọi quan sát lag/assignment thay bằng `kafka-consumer-groups --describe`.
- Mỗi group chính có thêm một group `...-retry` (1 partition), nên một instance Account Service có 6 consumer Kafka.
- Với `--reset-offsets`/`kill`, thời gian là thời gian thật đo từ log/timestamp của message.

## Tổng hợp

| Thí nghiệm | Script | Khớp kỳ vọng |
|---|---|---|
| 10.1 rebalance 1→4 instance | `01-rebalance.sh` | Có |
| 10.2 kill consumer | `02-kill-consumer.sh` | Có (xem lưu ý về cửa sổ kill) |
| 10.3 100 transfer song song | `03-parallel-base.sh` | Có |
| 10.3A key random | `03a-random-key.sh` | Có |
| 10.3B trộn trừ và cộng | `03b-mixed.sh` | Có |
| 10.3C lost update | `03c-lost-update.sh` | Có (thấy lỗi) |
| 10.4 tắt Kafka | `04-kafka-down.sh` | Có |
| 10.5a poison | `05a-poison.sh` | Có, lệch nhỏ về tên exception |
| 10.5b lỗi tạm thời | `05b-transient-postgres.sh` | Có |
| 10.5c lỗi vĩnh viễn | `05c-permanent-failure.sh` | Có |
| 10.5d replay | `05d-replay.sh` | Có |
| 10.5e compensation | `05e-compensation.sh` | Có |
| 10.6 reset offset | `06-reset-offsets.sh` | Có |
| 10.7 consumer lag | `07-consumer-lag.sh` | Có (CLI thay Kafka UI) |

Không phát hiện lỗi production nào trong `src/` khi chạy các thí nghiệm. Các điểm lệch/đáng chú ý nằm ở từng mục và ở cuối tài liệu.

---

## 10.1 Rebalance khi thêm instance Account Service

- **Setup:** `01-rebalance.sh`; bật tuần tự 4 instance AccountService (cổng 5002, 5012, 5022, 5032), cùng group `account-service.transfer-requested` (topic `transfer.requested`, 3 partition). Cuối cùng `kill -9` instance thứ 2.
- **Lệnh quan sát:** `kafka-consumer-groups.sh --describe --group account-service.transfer-requested [--members --verbose]`.
- **Kết quả quan sát:**
  - 1 instance: giữ cả partition 0, 1, 2.
  - 2 instance: `transfer.requested:0` cho một instance, `transfer.requested:1,2` cho instance kia.
  - 3 instance: mỗi instance 1 partition (0, 2, 1).
  - 4 instance: 4 member trong group; ba member có 1 partition, member thứ 4 có `#PARTITIONS = 0` (nằm không). Group retry `...-transfer-requested-retry` (1 partition) thì 3 trong 4 member không có partition nào.
  - `kill -9` instance thứ 2: sau khoảng 5 giây (broker thấy socket đóng) instance đang rảnh nhận partition, lại đủ 3 consumer giữ 3 partition.
- **Khớp kỳ vọng:** Có. Script PASS cả 7 kỳ vọng.
- **Giải thích:** Số consumer hoạt động trong một group bị chặn trên bởi số partition; consumer thừa chỉ là dự phòng và nhận lại partition khi có instance chết.

## 10.2 Kill consumer giữa chừng

- **Setup:** `02-kill-consumer.sh`; Account Service chạy với `Experiments__ConsumerDelayMs=1500`. Nguồn 1000, đích 0, 20 transfer x 10.
- **Phần 1 (kill -9 khi đang xử lý):** kill sau khi 4 `DEBIT` đã ghi. Trước và sau kill, offset đã commit của partition 2 là 4 (end 20, lag 16); partition 0: 11/11. Bật lại không delay: cả 20 transfer COMPLETED, 20 dòng `DEBIT`, nguồn 800.00, đích 200.00, `balance = initial + ledger` đúng cho cả hai.
- **Lưu ý:** vì delay nằm **trước** transaction nên cú kill rơi vào lúc chưa ghi gì; log không có message trùng (0 dòng "Duplicate"). Phần 1 chứng minh "chưa commit offset thì giao lại và xử lý đúng một lần", nhưng chưa chạm cửa sổ "DB đã commit, offset chưa commit".
- **Phần 2 (mô phỏng cửa sổ nguy hiểm):** dừng service, `--reset-offsets --shift-by -3` partition 2 (offset mới 17), bật lại. Log có đúng 3 dòng `Duplicate TransferRequested ... already processed, skipped`; vẫn 20 dòng `DEBIT`, nguồn vẫn 800.00, ledger khớp.
- **Khớp kỳ vọng:** Có (không trừ hai lần).
- **Giải thích:** `processed_messages` (inbox) trong cùng transaction với số dư/ledger làm cho xử lý lại một message vô hại; unique index `ledger_entries(transfer_id, type)` là lớp thứ hai.

## 10.3 100 transfer song song từ một tài khoản

- **Setup:** `03-parallel-base.sh`; nguồn 1000, đích 0; 100 transfer x 20, 25 request đồng thời.
- **Kết quả:** 50 COMPLETED, 50 FAILED; nguồn 0.00, đích 1000.00; không có số dư âm; ledger khớp số dư. Offset cuối `transfer.requested` trước → sau: p0 11 → 111, p1 20 → 20, p2 20 → 20, tức cả 100 message vào **một** partition (key = `fromAccountId`). Trong 50 transfer tạo sớm nhất theo `created_at`, 49 thành công (HTTP song song nên thứ tự tạo khác thứ tự gửi).
- **Khớp kỳ vọng:** Có.
- **Giải thích:** `UPDATE ... WHERE balance >= @amount` nguyên tử + `CHECK (balance >= 0)` (ADR 0002); key chỉ quyết định thứ tự.

### Biến thể A: key random

- **Setup:** `03a-random-key.sh`, TransferService với `Experiments__RandomTransferRequestedKey=true`.
- **Kết quả:** offset cuối p0 111 → 148 (+37), p1 20 → 49 (+29), p2 20 → 54 (+34): 100 message rải ra 3 partition. Vẫn 50 COMPLETED, 50 FAILED, nguồn 0.00, đích 1000.00, ledger khớp. (Lần này 50/50 transfer sớm nhất thành công; do 100 request HTTP song song nên không suy ra được gì chắc chắn về thứ tự.)
- **Khớp kỳ vọng:** Có. **Giải thích:** đúng nhờ DB, không nhờ key.

### Biến thể B: trộn trừ và cộng

- **Setup:** `03b-mixed.sh`; A, B, C mỗi tài khoản 1000; 30 x (A→B), 30 x (B→A), 30 x (C→A), mỗi transfer 10, 30 request đồng thời.
- **Kết quả:** 90/90 COMPLETED; A = 1300.00, B = 1000.00, C = 700.00 (tổng 3000.00); cả ba tài khoản thỏa `balance = initial + ledger`.
- **Khớp kỳ vọng:** Có.

### Biến thể C: lost update

- **Setup:** `N=40 ./03c-lost-update.sh`; Account Service với `Experiments__UnsafeReadModifyWrite=true`, `Experiments__UnsafeDelayMs=20`; cùng tải như B nhưng 40 transfer mỗi loại.
- **Kết quả:** 120/120 COMPLETED nhưng B = **1050.00** trong khi `initial 1000 + ledger 0.00 = 1000.00` (lệch +50.00: mất 5 lệnh trừ); A = 1400.00 và C = 600.00 đúng lần này. Tổng số dư = **3050.00** thay vì 3000.00 (tiền tự sinh ra).
- **Khớp kỳ vọng:** Có, thấy được lỗi. Lần chạy đầu tiên với N=30 của biến thể B an toàn không có lệch; với cờ unsafe, mức lệch phụ thuộc vào thời điểm trùng nhau nên mỗi lần chạy mỗi khác (tài khoản nào bị, bao nhiêu).
- **Giải thích:** đọc-rồi-ghi trong C# làm hai transaction cùng đọc số dư cũ và ghi đè lẫn nhau; ledger (unique index) vẫn ghi đủ nên ledger và số dư không khớp. Đây là lý do ADR 0002 bắt buộc `UPDATE` có điều kiện.

## 10.4 Tắt Kafka khi gọi API

- **Setup:** `04-kafka-down.sh`; TransferService và AccountService đang chạy, `docker stop tm-kafka`, gửi 5 transfer x 25, đợi, `docker start tm-kafka`.
- **Kết quả:** cả 5 POST trả `202 Accepted`; 5 transfer `PENDING`; 5 dòng `outbox_messages` có `sent_at IS NULL` (cột `attempts = 0`, `last_error` rỗng: publisher chưa thử gửi trong khoảng đó). Sau `docker start tm-kafka` (healthy sau ~8 s) cả 5 COMPLETED, không còn dòng outbox chưa gửi, nguồn 875.00, ledger khớp.
- **Khớp kỳ vọng:** Có.
- **Giải thích:** API chỉ ghi transfer + outbox trong cùng một transaction Postgres, không phụ thuộc Kafka; publisher gửi khi Kafka sống lại.

## 10.5 Message lỗi

### (a) Poison

- **Setup:** `05a-poison.sh`; 3 message với key `poison-key` lên `transfer.requested`: `{this is not json`; JSON hợp lệ thiếu `eventId`; `eventType` lạ `NoSuchEvent`. Sau đó một transfer hợp lệ.
- **Kết quả:** cả 3 vào `transfer.requested.dlq` (offset 0, 1, 2), từ partition gốc 2 offset 179, 180, 181, đều `x-retry-count:0`, `x-original-topic:transfer.requested`, `x-consumer-group:account-service.transfer-requested`. `x-error-type`: `System.Text.Json.JsonReaderException` (JSON cú pháp sai), `System.Text.Json.JsonException` (thiếu `eventId`), `TransferMoney.Shared.Contracts.UnknownEventTypeException`. Transfer hợp lệ gửi ngay sau đó COMPLETED sau 1,6 s; không có bản copy nào lên `.retry`.
- **Khớp kỳ vọng:** Có, lệch nhỏ: PLAN viết `x-error-type = System.Text.Json.JsonException`, thực tế JSON cú pháp sai cho lớp con `JsonReaderException`; chỉ trường hợp thiếu `eventId` là đúng `JsonException`. Kết luận không đổi (vào thẳng DLQ).

### (b) Lỗi tạm thời: tắt Postgres

- **Setup:** `05b-transient-postgres.sh`; retry delay 2 s/4 s/6 s; Account Service `ConsumerDelayMs=3000`. Gửi transfer 100 từ nguồn 500; 2 s sau `docker stop tm-postgres`.
- **Kết quả:** sau ~13 s (3 lần thử tại chỗ) message xuất hiện trên `transfer.requested.retry` offset 0: `x-retry-count:1`, `x-retry-not-before` = timestamp + 2 s, `x-error:Failed to connect to 127.0.0.1:5432`, `x-error-type:Npgsql.NpgsqlException`, `x-original-offset:183`. Bật lại Postgres (healthy sau ~5 s): transfer COMPLETED; nguồn 400.00, đích 100.00, đúng 1 dòng `DEBIT`.
- **Khớp kỳ vọng:** Có. Service không bị crash khi Postgres chết.
- **Giải thích:** lỗi hạ tầng được retry; inbox nằm trong transaction nên không có tác dụng phụ từ lần thử thất bại.

### (c) Lỗi vĩnh viễn

- **Setup:** `05c-permanent-failure.sh` với delay thật (5 s/30 s/2 phút); `Experiments__ThrowInDebitForAccountId=<nguồn>`.
- **Kết quả:** 3 bản copy trên `transfer.requested.retry` (cùng `x-original-partition:0`, `x-original-offset:239`, `x-error-type:System.InvalidOperationException`), `x-retry-count` 1 → 2 → 3, `x-retry-not-before` lần lượt +5 s, +30 s, +120 s. Khoảng cách giữa các lần produce: **5,03 s**, **30,05 s**, **120,13 s**; vào `transfer.requested.dlq` (offset 3, `x-retry-count:3`) 162 s sau request (khoảng 3 s đầu là các lần thử tại chỗ 1 s + 2 s). Trong lúc đó 6/6 transfer của tài khoản khác COMPLETED (trong 6 s), transfer lỗi vẫn `PENDING`, số dư nguồn 500 không đổi.
- **Khớp kỳ vọng:** Có.

### (d) Replay

- **Setup:** `05d-replay.sh` dùng state của (c); tắt cờ, `dotnet run --project tools/DlqReplay -- list transfer.requested` rồi `replay transfer.requested --offset 3`.
- **Kết quả:** `list` hiện 4 message (3 poison của (a) và message của (c) với `RETRY=3`). Replay offset 3 → `transfer.requested [0] @ 242`, transfer COMPLETED sau ~4 s; nguồn 400.00, đích 100.00. Replay lần hai (`@ 243`) → log `Duplicate TransferRequested ... skipped` 1 dòng, ledger vẫn 1 dòng, số dư vẫn 400.00. Tool in "Group ops.dlq-replay stays at offset 0 (offset 3 was replayed out of order)" vì replay theo `--offset` không đẩy offset group vượt các message chưa replay; vì vậy replay lần hai vẫn gửi lại được, và chính inbox chặn.
- **Khớp kỳ vọng:** Có.

### (e) Compensation

- **Setup:** `05e-compensation.sh`; Account Service `ConsumerDelayMs=700`; chuyển 120 từ nguồn (500) tới Dave (LOCKED, 300).
- **Kết quả:** chuỗi trạng thái poll được `PENDING → DEBITED → REFUNDING → FAILED`, `failureReason = ACCOUNT_NOT_ACTIVE`; ledger nguồn `DEBIT 120.00`, `REFUND 120.00`; số dư nguồn 500.00; Dave vẫn 300.00.
- **Khớp kỳ vọng:** Có. Không có delay thì các trạng thái trung gian trôi qua trong vài chục ms nên có thể bị poll bỏ sót; đó là lý do dùng `ConsumerDelayMs`.

## 10.6 Reset offset consumer group

- **Setup:** `06-reset-offsets.sh`; 10 transfer x 10; dừng Account Service; reset 3 group `account-service.transfer-requested`, `.account-credit-requested`, `.account-refund-requested`; bật lại.
- **Giai đoạn 1 (`--to-datetime`, chỉ batch vừa tạo):** lag sau reset = 20 (10 debit + 10 credit); sau khi chạy lại: 20 dòng log "Duplicate/already processed" từ inbox; snapshot trước = sau: `sum(balance)=16050.00 ledger=772 inbox=876 outbox=1266 completed=382 failed=104`; DLQ `transfer.requested.dlq` vẫn 4.
- **Giai đoạn 2 (`--to-earliest`, toàn bộ lịch sử):** lag sau reset = 889 message; lag về 0 sau ~11 s; 880 dòng log bỏ qua; snapshot **không đổi** (cùng các con số trên). DLQ `transfer.requested.dlq` tăng 4 → 7: 3 message poison của 05a bị đưa vào DLQ lần nữa, là tác dụng phụ đã dự đoán (poison nằm ngay trên topic gốc).
- **Khớp kỳ vọng:** Có. Số dư, ledger, inbox, outbox và trạng thái transfer không đổi dù replay toàn bộ lịch sử.
- **Giải thích:** inbox + unique ledger làm replay idempotent. Số inbox không tăng vì mỗi `eventId` đã có dòng.

## 10.7 Consumer lag

- **Setup:** `07-consumer-lag.sh`; Account Service `ConsumerDelayMs=800`; 60 transfer từ 60 nguồn khác nhau gửi cùng lúc; lấy mẫu mỗi ~5 s (CLI thay Kafka UI).
- **Kết quả:** lag `account-service.transfer-requested` theo thời gian: 59 (t=+12 s), 53, 47, 40, 35, 29 (t=+37 s), giảm ~1 message mỗi 0,8 s; group `account-service.account-credit-requested` lag 1-2. Tổng lag lớn nhất 60. Restart không có delay: lag về 0 trong ~10 s; 60/60 COMPLETED, đích 600.00.
- **Khớp kỳ vọng:** Có.
- **Giải thích:** một consumer thread xử lý tuần tự nên tốc độ xử lý ~ 1/delay; vì có sleep trong handler, lag tăng khi producer nhanh hơn.

---

## Các điểm đáng chú ý (không phải lỗi production)

1. **Tên exception của poison JSON hỏng** là `JsonReaderException` (lớp con của `JsonException`), không đúng chữ `System.Text.Json.JsonException` như PLAN 10.5; nên sửa câu trong PLAN.
2. **Thí nghiệm 10.2 phần 1** không tạo được "DB commit rồi mới chết" vì delay nằm trước transaction; script bù bằng phần 2 (lùi offset).
3. **`outbox_messages.attempts = 0` khi Kafka tắt:** publisher không ghi lại lần thử thất bại trong khoảng 5 s quan sát (có thể do producer của Confluent chỉ block/retry nội bộ). Không ảnh hưởng tính đúng.
4. **Cờ unsafe (10.3C)** cho kết quả khác nhau mỗi lần; script tăng tải (N=40) để bắt được.
5. `kill -9` instance Account Service thấy rebalance sau ~5 s chứ không phải chờ hết session timeout, vì broker phát hiện đóng socket.
6. Một số process `AccountService` khác (không phải của script) xuất hiện trong lúc chạy; có thể do agent khác chạy song song, các script ở đây chỉ dừng process do chính nó bật.
