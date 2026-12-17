# Giai đoạn 1 – Hello Kafka

Hai console app nhỏ để làm quen với topic, partition, key, consumer group và offset trước khi đụng vào saga chuyển tiền.

| Project | Việc làm |
|---|---|
| `HelloKafka.Producer` | Gửi N message `HelloMessage` lên topic `demo.hello` (3 partition), in ra key → partition, offset |
| `HelloKafka.Consumer` | Đọc `demo.hello` trong một consumer group, in partition/offset/key/value, commit thủ công sau mỗi message |

Cả hai dùng chung cấu hình Kafka trong `src/Shared/Kafka/` (`KafkaConfigFactory`):
producer bật `EnableIdempotence = true`, `Acks = All`; consumer tắt auto-commit (`EnableAutoCommit = false`) và đọc từ đầu khi group chưa có offset (`AutoOffsetReset = Earliest`).

## Chuẩn bị

```bash
make up                       # docker compose up + tạo topic (demo.hello, ...)
dotnet build TransferMoney.slnx
```

Kafka UI: <http://localhost:8080> → Topics → `demo.hello` để xem message theo từng partition; Consumers để xem offset và lag của từng group.

Địa chỉ broker mặc định là `localhost:9092` (file `appsettings.json` trong mỗi project). Đổi bằng biến môi trường, ví dụ `Kafka__BootstrapServers=otherhost:9092`. Các service trong `src/` cũng vậy: nếu đổi user/password Postgres trong `.env`, đặt thêm `ConnectionStrings__Postgres=...` khi chạy service.

## Cách chạy

### Producer

```bash
# Mặc định: 10 message, key = "user-0", "user-1", "user-2", "user-0", ...
dotnet run --project samples/HelloKafka.Producer

dotnet run --project samples/HelloKafka.Producer -- --count 9
dotnet run --project samples/HelloKafka.Producer -- --count 5 --key alice   # mọi message cùng key "alice"
dotnet run --project samples/HelloKafka.Producer -- --count 6 --no-key      # không có key (key = null)
```

Kết quả mẫu:

```
seq=0   key=user-0   -> partition=1 offset=0
seq=1   key=user-1   -> partition=2 offset=0
seq=2   key=user-2   -> partition=2 offset=1
seq=3   key=user-0   -> partition=1 offset=1
...
```

> Lần đầu chạy trên broker mới có thể thấy dòng log `Failed to acquire idempotence PID ... Coordinator load in progress: retrying`. Đó là librdkafka đang chờ broker khởi tạo xong để cấp producer id cho chế độ idempotent; client tự retry, không phải lỗi.

### Consumer

```bash
dotnet run --project samples/HelloKafka.Consumer                        # group mặc định: hello-group
dotnet run --project samples/HelloKafka.Consumer -- --group my-group
```

Nếu topic `demo.hello` chưa tồn tại, consumer in `[consume error] UnknownTopicOrPart ...` kèm gợi ý chạy `make up` rồi thử lại sau 2 giây, không bị crash.

Dừng bằng **Ctrl+C**: consumer gọi `Close()` để rời group ngay, các consumer còn lại nhận partition luôn mà không phải chờ hết session timeout (~45 giây).

## Quan sát gì

### 1. Cùng key → cùng partition

Chạy producer với key mặc định và nhìn cột `partition`: mọi message `user-0` luôn vào cùng một partition, `user-2` cũng vậy.
Producer chọn partition bằng `murmur2(key) % số partition` (dự án đặt `Partitioner = Murmur2Random` trong `KafkaConfigFactory` để khớp với client Java và Kafka UI; mặc định của librdkafka là CRC32 nên cùng một key có thể vào partition khác), nên **thứ tự chỉ được đảm bảo trong một partition** — đây chính là lý do dự án dùng `accountId` làm key: mọi giao dịch của một tài khoản được xử lý lần lượt.

Để ý thêm:
- Hai key **khác nhau** vẫn có thể rơi vào **cùng** partition (ví dụ `user-1` và `user-2` đều vào partition 2 ở trên, partition 0 không nhận gì). Chỉ có 3 partition nên trùng hash là bình thường; key quyết định thứ tự, không đảm bảo chia đều.
- `--key alice`: tất cả vào một partition, offset tăng liên tục.
- `--no-key`: client tự chọn partition (librdkafka "dính" vào một partition trong một khoảng ngắn rồi đổi), nên message rải ra nhiều partition và **không có thứ tự chung**.

### 2. Hai consumer cùng group → chia partition

Mở 2 (hoặc 3) terminal, chạy cùng một group:

```bash
dotnet run --project samples/HelloKafka.Consumer -- --group demo
```

Consumer đầu tiên in `ASSIGNED: partitions [0, 1, 2]`. Khi consumer thứ hai vào, có **rebalance**: consumer cũ in `REVOKED` rồi `ASSIGNED: partitions [2]`, consumer mới nhận `[0, 1]`. Chạy producer: mỗi message chỉ được **một** consumer trong group đọc.

Chạy 4 consumer cho 3 partition → một consumer không được gán partition nào (`ASSIGNED: (none)`) và ngồi chơi. Số partition là giới hạn độ song song của một group.

Tắt một consumer (Ctrl+C) → các consumer còn lại được gán lại partition của nó.

### 3. Khác group → mỗi group nhận đủ tất cả message

```bash
dotnet run --project samples/HelloKafka.Consumer -- --group group-a
dotnet run --project samples/HelloKafka.Consumer -- --group group-b
```

Cả hai đều đọc toàn bộ message. Mỗi group có offset riêng, giống như mỗi service (Account, Notification) đọc cùng một topic mà không ảnh hưởng nhau.

### 4. Restart consumer → đọc tiếp từ offset đã commit

1. Chạy consumer, đọc hết message, Ctrl+C.
2. Chạy lại cùng group: không in lại message cũ, vì group đã commit offset.
3. Chạy producer thêm vài message trong lúc consumer tắt, rồi bật consumer: nó đọc đúng các message mới.

Consumer commit **sau khi** xử lý xong từng message (`consumer.Commit(result)`), nên nếu chết giữa chừng thì message chưa commit sẽ được đọc lại (at-least-once: có thể trùng, không bao giờ mất). Giai đoạn 3 sẽ xử lý chuyện trùng bằng bảng `processed_messages`.

Xem offset đã commit và lag:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group hello-group
```

Muốn đọc lại từ đầu (replay): dùng một `--group` mới, hoặc reset offset khi group đang không có consumer nào chạy:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --group hello-group --topic demo.hello \
  --reset-offsets --to-earliest --execute
```
