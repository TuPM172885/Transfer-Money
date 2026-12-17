# Scripts thí nghiệm (docs/PLAN.md mục 10)

Mỗi thí nghiệm là một script bash chạy được độc lập: tự build, tự bật/tắt các service cần thiết (log ở `scripts/experiments/.logs/*.log`, đã nằm trong `.gitignore`), tạo tài khoản mới cho mỗi lần chạy (chạy lại được nhiều lần), in `PASS`/`FAIL` cho từng kỳ vọng và trả về exit code = số kỳ vọng không khớp. Kết quả đã quan sát được ghi ở `docs/experiments.md`.

## Chuẩn bị

```bash
make up            # Kafka, Kafka UI, Postgres, Redis + tạo topic
```

- Cần `docker`, `dotnet` (10), `curl`, `jq`. Các script gọi `docker exec tm-postgres psql ...` và `docker exec tm-kafka /opt/kafka/bin/...`.
- Không để service nào đang chạy ở các cổng 5001, 5002, 5003, 5012, 5022, 5032 (script sẽ báo lỗi và dừng).
- Mỗi script tự dừng mọi service nó đã bật khi kết thúc (kể cả khi Ctrl+C). Chạy các script **lần lượt**, không chạy song song (chung cổng và chung group).
- `lib.sh` chứa hàm dùng chung: bật/tắt service (`start_account`, `start_transfer`, `stop_service <tag> [KILL]`), chờ health, tạo tài khoản/transfer có `Idempotency-Key`, chờ trạng thái cuối, kiểm tra bất biến `số dư = số dư đầu + tổng ledger`, đọc lag/offset/assignment của consumer group, đọc topic kèm header.
- Service được bật bằng `dotnet run --no-build --no-launch-profile --urls http://localhost:<port>`; lib build một lần ở đầu mỗi script.
- Cờ thí nghiệm truyền qua biến môi trường của tiến trình service (`Experiments__...`). Các cờ này **chỉ để thí nghiệm**.
- Để chạy nhanh, 05b và 05d rút ngắn delay retry bằng `Kafka__Retry__RetryDelays__0..2=2s/4s/6s` (mặc định ADR 0004 là 5 s / 30 s / 2 phút). 05c mặc định chạy đúng delay thật (~3 phút); `SHORT=1 ./05c-permanent-failure.sh` để rút ngắn.

| Script | Thí nghiệm | Thời gian |
|---|---|---|
| `01-rebalance.sh` | 10.1 | ~2 phút |
| `02-kill-consumer.sh` | 10.2 | ~2 phút |
| `03-parallel-base.sh` | 10.3 | ~30 s |
| `03a-random-key.sh` | 10.3 biến thể A | ~30 s |
| `03b-mixed.sh` | 10.3 biến thể B | ~30 s |
| `03c-lost-update.sh` | 10.3 biến thể C | ~30 s |
| `04-kafka-down.sh` | 10.4 | ~30 s |
| `05a-poison.sh` | 10.5 (a) poison | ~30 s |
| `05b-transient-postgres.sh` | 10.5 (b) lỗi tạm thời | ~40 s |
| `05c-permanent-failure.sh` | 10.5 (c) lỗi vĩnh viễn | ~3 phút |
| `05d-replay.sh` | 10.5 (d) replay DLQ | ~40 s |
| `05e-compensation.sh` | 10.5 (e) compensation | ~20 s |
| `06-reset-offsets.sh` | 10.6 | ~1 phút |
| `07-consumer-lag.sh` | 10.7 | ~1 phút |
| `run-all.sh` | chạy tất cả theo thứ tự | ~15 phút |

---

## 10.1 `01-rebalance.sh` – 1, 2, 3, 4 instance Account Service

Bật lần lượt 4 instance (cổng 5002, 5012, 5022, 5032) rồi `kill -9` instance thứ 2.
**Quan sát:** in assignment của group `account-service.transfer-requested` (3 partition) sau mỗi lần thêm instance; cũng xem được bằng `docker exec tm-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group account-service.transfer-requested --members --verbose`. Các instance cùng `client.id = account-service`, nên phân biệt bằng member id (đoạn cuối của CONSUMER-ID).
**Kỳ vọng:** 1 instance giữ cả 3 partition; 2 instance chia 2+1; 3 instance mỗi cái 1 partition; instance thứ 4 có `#PARTITIONS = 0` (nằm không). Sau khi một instance bị kill, partition của nó chuyển cho instance đang rảnh (cần chờ session timeout nếu process chết đột ngột). Các group `...-retry` chỉ có 1 partition nên chỉ 1 instance làm việc.

## 10.2 `02-kill-consumer.sh` – kill consumer giữa chừng

Phần 1: Account Service chạy với `Experiments__ConsumerDelayMs=1500` (handler ngủ trước khi xử lý), gửi 20 transfer, `kill -9` khi mới trừ được vài cái, bật lại không có delay.
Phần 2 (cửa sổ nguy hiểm "DB đã commit, offset chưa commit"): dừng service, lùi offset của group 3 message bằng `--reset-offsets --shift-by -3`, bật lại.
**Quan sát:** offset đã commit / lag trước và sau khi kill, số dòng `DEBIT` trong ledger, log `Duplicate TransferRequested ... skipped`.
**Kỳ vọng:** mỗi transfer đúng một dòng `DEBIT`, số dư nguồn = 1000 - 20x10, ledger khớp; message giao lại bị inbox (`processed_messages`) bỏ qua, không trừ hai lần.

## 10.3 Bắn 100 giao dịch song song

- `03-parallel-base.sh`: 100 transfer x 20 từ một tài khoản có 1000, đồng thời 25 request. **Kỳ vọng:** đúng 50 COMPLETED, 50 FAILED (`INSUFFICIENT_FUNDS`), số dư nguồn 0 (không âm), đích 1000, ledger khớp. In offset cuối từng partition của `transfer.requested` trước/sau: với key = `fromAccountId` cả 100 message vào **một** partition.
- `03a-random-key.sh` (biến thể A): TransferService chạy với `Experiments__RandomTransferRequestedKey=true`. **Kỳ vọng:** 100 message rải ra 3 partition, thứ tự trừ đổi (tập transfer bị từ chối có thể khác) nhưng kết quả 50/50 và số dư vẫn đúng.
- `03b-mixed.sh` (biến thể B): A→B, B→A, C→A, mỗi loại 30 transfer x 10, bắn cùng lúc. **Kỳ vọng:** A = 1300, B = 1000, C = 700, tổng 3000, ledger khớp số dư.
- `03c-lost-update.sh` (biến thể C, để thấy lỗi): như B nhưng Account Service chạy với `Experiments__UnsafeReadModifyWrite=true` + `Experiments__UnsafeDelayMs=20` (đọc số dư vào C#, ngủ 20 ms, ghi số tuyệt đối). Script dùng 40 transfer mỗi loại (`N=40`); chỉnh `N`, `UNSAFE_DELAY_MS` nếu một lần chạy không bắt được. **Kỳ vọng:** script PASS khi **thấy** lỗi: ít nhất một tài khoản có `số dư != số dư đầu + tổng ledger` và tổng số dư khác 3000.

## 10.4 `04-kafka-down.sh` – tắt Kafka khi gọi API

`docker stop tm-kafka`, gửi 5 transfer, sau đó `docker start tm-kafka`.
**Quan sát:** HTTP status của từng POST, trạng thái transfer, số dòng `outbox_messages` còn `sent_at IS NULL`, thời gian đến khi COMPLETED.
**Kỳ vọng:** mọi POST trả 202; transfer `PENDING`, 5 dòng outbox chưa gửi; khi Kafka sống lại outbox gửi hết, transfer COMPLETED, số dư đúng.

## 10.5 Message lỗi: poison, retry, DLQ

- `05a-poison.sh`: gửi 3 message hỏng lên `transfer.requested` (JSON hỏng, thiếu `eventId`, `eventType` lạ), rồi một transfer hợp lệ. **Quan sát:** nội dung `transfer.requested.dlq` kèm header. **Kỳ vọng:** cả 3 vào DLQ với `x-retry-count:0`, `x-error-type` là `JsonException` (JSON cú pháp sai thì là lớp con `JsonReaderException`), transfer hợp lệ COMPLETED ngay.
- `05b-transient-postgres.sh`: `docker stop tm-postgres` lúc handler đang xử lý (Account Service có `ConsumerDelayMs=3000` để canh thời điểm), chờ message sang `transfer.requested.retry`, `docker start tm-postgres`. **Kỳ vọng:** có bản copy trên `.retry` (`x-retry-count:1`, `x-error-type:Npgsql.NpgsqlException`), sau đó transfer COMPLETED, trừ đúng một lần.
- `05c-permanent-failure.sh`: `Experiments__ThrowInDebitForAccountId=<nguồn>`. **Quan sát:** các bản copy trên `transfer.requested.retry` và bản trên `.dlq` kèm timestamp; 6 transfer của tài khoản khác chạy trong lúc đó. **Kỳ vọng:** `x-retry-count` 1 → 2 → 3, khoảng cách giữa các bản copy ~5 s, ~30 s, ~2 phút, rồi vào DLQ (`x-retry-count:3`); transfer lỗi kẹt `PENDING`, số dư nguồn không đổi; transfer khác vẫn COMPLETED. Ghi state cho 05d.
- `05d-replay.sh`: tắt cờ, `dotnet run --project tools/DlqReplay -- replay transfer.requested --offset N`, rồi replay lần hai. **Kỳ vọng:** lần một transfer COMPLETED, trừ đúng một lần; lần hai inbox bỏ qua (ledger và số dư không đổi). Nếu chưa có state của 05c, script tự chạy 05c với `SHORT=1`.
- `05e-compensation.sh`: chuyển tới Dave (LOCKED), Account Service có `ConsumerDelayMs=700` để các trạng thái đủ lâu cho việc poll. **Kỳ vọng:** `PENDING → DEBITED → REFUNDING → FAILED` (`failureReason = ACCOUNT_NOT_ACTIVE`), số dư nguồn về như cũ, ledger có `DEBIT` + `REFUND`.

## 10.6 `06-reset-offsets.sh` – reset offset

Dừng Account Service, `kafka-consumer-groups --reset-offsets` cho 3 group (`account-service.transfer-requested`, `.account-credit-requested`, `.account-refund-requested`), bật lại để replay. Giai đoạn 1: `--to-datetime` (chỉ batch của script); giai đoạn 2: `--to-earliest` (toàn bộ lịch sử; `FULL=0` để bỏ qua).
**Quan sát:** lag ngay sau khi reset (số message sẽ replay), số dòng log inbox bỏ qua, ảnh chụp `sum(balance)`, số dòng ledger/inbox/outbox, số transfer COMPLETED/FAILED trước và sau.
**Kỳ vọng:** mọi con số trong ảnh chụp giữ nguyên. Tác dụng phụ đã biết của `--to-earliest`: các message poison của 05a nằm ngay trên `transfer.requested` nên bị đưa vào DLQ thêm một lần nữa. Nên chạy sau các thí nghiệm khác.

## 10.7 `07-consumer-lag.sh` – consumer lag

Account Service chạy với `Experiments__ConsumerDelayMs=800`, gửi 60 transfer cùng lúc, lấy mẫu lag của hai group, rồi khởi động lại không có delay.
**Quan sát:** bảng lag theo thời gian. Kafka UI (http://localhost:8080, mục Consumers) cho cùng số liệu; script dùng `kafka-consumer-groups --describe` để chạy được không cần giao diện.
**Kỳ vọng:** lag của `account-service.transfer-requested` tăng lên ~60 rồi giảm dần ~1 message mỗi 0,8 s; sau khi bỏ delay lag về 0 trong vài giây, 60 transfer COMPLETED.
