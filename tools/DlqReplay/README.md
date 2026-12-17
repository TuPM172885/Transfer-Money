# DlqReplay – xem và replay Dead Letter Queue

Công cụ dòng lệnh cho người vận hành (ADR 0004 mục 7). Mỗi topic được consume `<t>` có một DLQ `<t>.dlq`; message rơi vào đó khi:

- không deserialize được (JSON hỏng, `eventType` lạ) hoặc handler ném `PoisonMessageException` → vào thẳng DLQ, `x-retry-count = 0`;
- lỗi khác: 3 lần thử tại chỗ → 3 vòng trên `<t>.retry` → DLQ, `x-retry-count = 3`.

DLQ không có consumer tự động. Message nằm đó tới khi có người xem và quyết định replay.

## Cách dùng

Tham số `<topic>` là **topic gốc** (ví dụ `account.credit-requested`), công cụ tự đọc `<topic>.dlq`.

```bash
# Liệt kê message trong account.credit-requested.dlq
dotnet run --project tools/DlqReplay -- list account.credit-requested

# Replay một message theo offset trong DLQ
dotnet run --project tools/DlqReplay -- replay account.credit-requested --offset 1

# Replay mọi message chưa replay
dotnet run --project tools/DlqReplay -- replay account.credit-requested --all
```

Kết quả `list`:

```
account.credit-requested.dlq: offsets 0..1 (2 message(s)), group ops.dlq-replay replayed up to offset 0

OFFSET  REPLAYED KEY                                  EVENT TYPE           RETRY ERROR
0       no       poison-key                           ?                    0     [JsonReaderException] 'n' is an invalid start ...
1       no       22222222-2222-2222-2222-222222222222 CreditRequested      3     [InvalidOperationException] Experiment: ...
```

| Cột | Ý nghĩa |
|---|---|
| `OFFSET` | offset trong `<topic>.dlq` (dùng cho `--offset`) |
| `REPLAYED` | `yes` nếu offset nằm trước vị trí đã commit của group `ops.dlq-replay` |
| `KEY` | key gốc của message |
| `EVENT TYPE` | header `eventType` (`?` nếu không có, ví dụ message tự gõ tay) |
| `RETRY` | header `x-retry-count`: 0 = poison, 3 = đã chạy hết các vòng retry |
| `ERROR` | `x-error-type` (rút gọn) + `x-error` |

Muốn xem đầy đủ header (`x-original-topic`, `x-original-partition`, `x-original-offset`, `x-consumer-group`...) thì mở Kafka UI (http://localhost:8080) hoặc:

```bash
docker exec tm-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic account.credit-requested.dlq --from-beginning --timeout-ms 5000 \
  --property print.headers=true --property print.key=true --property print.offset=true
```

## Replay làm gì

1. Đọc message trong DLQ.
2. Produce lại lên topic gốc (header `x-original-topic`, nếu thiếu thì dùng `<topic>` trên dòng lệnh) **đúng byte value, đúng key**, giữ các header thường (`eventType`) và **bỏ mọi header `x-*`**. Trên topic gốc message trông như lần đầu, nên nếu lại lỗi thì nó đi lại từ đầu chu trình retry với `x-original-*` mới.
3. Đợi broker ack (`Acks=All`, producer idempotent), rồi mới **commit offset DLQ** trong group `ops.dlq-replay`.

`eventId` không đổi, nên:

- message thật ra đã được xử lý (ví dụ bản copy trùng) → inbox (`processed_messages`) của consumer bỏ qua;
- message chưa được xử lý → chạy như mới.

Về offset của group `ops.dlq-replay`:

- `--all` bắt đầu từ offset đã commit (hoặc đầu DLQ nếu chưa commit lần nào) tới cuối, commit sau từng message. Chạy `--all` hai lần thì lần hai không gửi lại gì.
- `--offset N` chỉ dời vị trí group nếu N đúng là message kế tiếp mà `--all` sẽ replay. Replay "nhảy cóc" một offset phía sau không commit, để `--all` không bỏ sót các message trước nó (nên message đó có thể bị `--all` gửi lại lần nữa; inbox chặn trùng).
- Chết giữa lúc gửi xong và commit → lần sau gửi lại message đó (at-least-once), inbox chặn trùng.

## Lưu ý

- **Chỉ replay sau khi đã sửa nguyên nhân** (bug, dữ liệu, tài khoản...). Replay khi lỗi vẫn còn thì message lại đi hết vòng retry rồi quay về DLQ.
- Message poison (JSON hỏng) replay bao nhiêu lần cũng quay lại DLQ ngay (thêm một bản mới ở cuối DLQ). Dùng `--offset` để chọn đúng message cần replay nếu DLQ có lẫn poison.
- DLQ có 1 partition (ADR 0004 mục 2), công cụ chỉ đọc partition 0.
- Cấu hình: `appsettings.json` cạnh file chạy (`Kafka:BootstrapServers`), ghi đè bằng biến môi trường, ví dụ `Kafka__BootstrapServers=localhost:9092`.

## Thí nghiệm: lỗi kéo dài → DLQ → replay

```bash
# 1. Account Service với cờ thí nghiệm: mọi credit vào Bob đều ném lỗi; rút ngắn delay retry cho nhanh
Kafka__Retry__RetryDelays__0=00:00:02 Kafka__Retry__RetryDelays__1=00:00:03 Kafka__Retry__RetryDelays__2=00:00:04 \
Experiments__FailCreditForAccountId=22222222-2222-2222-2222-222222222222 \
  dotnet run --project src/AccountService

# 2. Chuyển Alice -> Bob: log thấy 3 lần thử tại chỗ, 3 vòng retry, rồi "sending to account.credit-requested.dlq".
#    Transfer kẹt ở DEBITED.

# 3. Tắt Account Service, chạy lại KHÔNG có cờ Experiments__FailCreditForAccountId, rồi replay
dotnet run --project tools/DlqReplay -- replay account.credit-requested --all
#    Transfer chuyển sang COMPLETED.
```
