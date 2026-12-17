# Bài 00 – Hạ tầng Kafka (Phase 0)

## 1. Đã làm gì

- `docker-compose.yml`: một broker **Kafka 4.1.1 chạy KRaft** (1 node vừa là broker vừa là controller), **Kafka UI** (cổng 8080), Postgres 17, Redis 7.
- `scripts/create-topics.sh`: tạo toàn bộ topic của dự án, chạy lại nhiều lần không lỗi (`--if-not-exists`). Script **fail-fast**: nếu container `tm-kafka` chưa chạy/healthy thì dừng ngay với thông báo rõ ràng (`scripts/create-topics.sh:29-35`), và sau mỗi lần tạo nó kiểm tra số partition thực tế có khớp với khai báo không (`:43-50`), vì `--if-not-exists` im lặng giữ nguyên topic cũ dù khác số partition.
- `Makefile`: `make up` (khởi động stack và tạo topic), `make topics` (xem mô tả topic), `make reset` (xóa cả volume).

## 2. Khái niệm Kafka

### Broker
Broker là tiến trình Kafka lưu message và phục vụ producer/consumer. Production thường có 3 broker trở lên; ở local ta chỉ chạy 1 (`docker-compose.yml:5`, image `apache/kafka:4.1.1`). Dữ liệu nằm trong volume `kafka-data` (`docker-compose.yml:23` và `:25`), nên `docker compose down` không mất message, còn `down -v` (`make reset`) thì mất hết.

### KRaft thay ZooKeeper
Ngày trước Kafka cần một cụm ZooKeeper riêng để lưu metadata (danh sách topic, ai là leader của partition...). Từ Kafka 4.0 ZooKeeper bị loại bỏ: metadata do chính Kafka quản lý bằng giao thức **KRaft** (Raft), qua vai trò **controller**.

Trong repo:
- `KAFKA_PROCESS_ROLES: broker,controller` (`docker-compose.yml:11`): node này đóng cả hai vai.
- `KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093` (`:12`): nhóm controller chỉ có một thành viên là node 1.
- Listener `CONTROLLER://:9093` (`:13`) chỉ dùng cho giao tiếp nội bộ giữa các controller.

Bạn không phải cài, vận hành hay hiểu ZooKeeper: một container là đủ.

### Listener và advertised listener (cái bẫy kinh điển)
Dòng 13-16 của `docker-compose.yml`:

```
KAFKA_LISTENERS:            HOST://:9092,INTERNAL://:29092,CONTROLLER://:9093
KAFKA_ADVERTISED_LISTENERS: HOST://localhost:9092,INTERNAL://kafka:29092
```

- `LISTENERS` là **cổng broker lắng nghe**.
- `ADVERTISED_LISTENERS` là **địa chỉ broker nói với client "hãy kết nối lại vào đây"**.

Quy trình kết nối của một client: (1) kết nối tới `bootstrap.servers`, (2) hỏi metadata, broker trả về danh sách broker kèm *advertised address*, (3) client **ngắt và kết nối lại theo địa chỉ advertised** để produce/consume. Nếu địa chỉ advertised client không với tới được thì bước 3 hỏng, dù bước 1 thành công.

Vì vậy cần hai listener:

| Listener | Ai dùng | Địa chỉ client dùng |
|---|---|---|
| `HOST` (9092) | App .NET chạy trên máy bạn (`dotnet run`), CLI chạy trong container qua `localhost` | `localhost:9092` |
| `INTERNAL` (29092) | Container khác trong mạng compose (Kafka UI, sau này là service chạy trong Docker), và broker nói chuyện với chính nó (`KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL`, `:16`) | `kafka:29092` |

Kafka UI dùng `kafka:29092` (`docker-compose.yml:40`). Nếu một container khác trỏ vào `localhost:9092` thì `localhost` là chính container đó, không phải Kafka. Ngược lại nếu app trên máy host trỏ vào `kafka:29092` thì máy host không phân giải được tên `kafka`. Quy tắc nhớ: **cùng mạng Docker dùng `kafka:29092`, từ máy host dùng `localhost:9092`**. Các app trong repo đọc địa chỉ từ `Kafka:BootstrapServers` (`appsettings.json`, mặc định `localhost:9092`) và đổi được bằng biến môi trường `Kafka__BootstrapServers`.

`KAFKA_LISTENER_SECURITY_PROTOCOL_MAP` (`:15`) gán giao thức cho từng tên listener; ta dùng PLAINTEXT hết vì chỉ chạy local.

### Topic, partition, replication factor
- **Topic**: tên của một dòng message (như một "bảng log chỉ ghi thêm").
- **Partition**: topic được chia thành N partition; mỗi partition là một log có thứ tự, mỗi message có một **offset** tăng dần trong partition đó. Partition là đơn vị của **thứ tự** và của **song song** (số consumer tối đa trong một group).
- **Replication factor (RF)**: mỗi partition có bao nhiêu bản sao trên các broker khác nhau. RF=3 nghĩa là sống sót khi mất 2 broker. Ở local chỉ có 1 broker nên RF phải bằng 1 (`scripts/create-topics.sh:41`, `--replication-factor 1`).

Danh sách topic và số partition khai báo ở hai nơi phải khớp nhau: `scripts/create-topics.sh:12-27` và `src/Shared/Contracts/Topics.cs:41-56` (`Topics.All`). Hầu hết topic có 3 partition; `transfer.requested.retry` và `.dlq` chỉ 1 partition.

Các cấu hình RF=1 trong compose (`docker-compose.yml:19-21`: `OFFSETS_TOPIC_REPLICATION_FACTOR`, `TRANSACTION_STATE_LOG_*`) tồn tại vì Kafka có các topic nội bộ (`__consumer_offsets` lưu offset đã commit của các group); mặc định chúng đòi RF=3 nên với 1 broker phải hạ xuống 1, nếu không consumer group không hoạt động. `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0` (`:22`) bỏ độ trễ 3 giây khi group mới tạo, để demo phản hồi nhanh.

### Auto-create topic bị tắt
`KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"` (`docker-compose.yml:18`).

## 3. Vì sao làm như vậy

- **Vì sao tắt auto-create?** Nếu bật, chỉ cần gõ sai tên topic (`transfer.requestd`) là broker lặng lẽ tạo topic mới với số partition mặc định (thường 1), producer vui vẻ gửi vào đó còn consumer chờ mãi ở topic đúng. Lỗi sai chính tả biến thành "message biến mất". Tắt đi thì gửi vào topic không tồn tại báo lỗi ngay, và số partition/RF luôn do ta quyết định có chủ đích trong `create-topics.sh`. Đánh đổi: phải nhớ chạy `make up` (hoặc `./scripts/create-topics.sh`) trước khi chạy app.
- **Vì sao 3 partition?** Đủ để thấy hiện tượng chia partition giữa 2-3 consumer và key hashing, mà vẫn dễ đọc. Ít hơn thì không thấy được rebalance; nhiều hơn thì khó quan sát.
- **Vì sao 1 broker, RF=1?** Học khái niệm chứ không học vận hành cluster. Hệ quả cần biết: ở local, `Acks=All` thực ra chỉ chờ 1 bản (bản của leader), nên chưa thấy hết ý nghĩa của nó. Trên production với RF=3 và `min.insync.replicas=2` thì mới khác biệt.
- **Vì sao Kafka UI nối `INTERNAL` mà không nối `HOST`?** Nó chạy trong container; xem phần listener ở trên.

## 4. Tự kiểm chứng

Giả sử stack đang chạy (`make up`). Tất cả lệnh dưới đã được chạy thật trên repo này.

**Kiểm tra container khỏe:**

```bash
docker compose ps --format '{{.Name}} {{.Status}}'
```
```
tm-kafka Up 11 minutes (healthy)
tm-kafka-ui Up 11 minutes (healthy)
tm-postgres Up 11 minutes (healthy)
tm-redis Up 11 minutes (healthy)
```

**Liệt kê topic:**

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```
Kết quả gồm `account.credit-failed`, `account.credit-requested`, `account.credited`, `account.debit-failed`, `account.debited`, `account.refund-requested`, `account.refunded`, `demo.hello`, `transfer.completed`, `transfer.failed`, `transfer.requested`, `transfer.requested.dlq`, `transfer.requested.retry` (và có thể cả `__consumer_offsets` nếu đã có consumer group nào chạy).

**Mô tả một topic:**

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic demo.hello
```
```
Topic: demo.hello  TopicId: ...  PartitionCount: 3  ReplicationFactor: 1  Configs: min.insync.replicas=1
  Topic: demo.hello  Partition: 0  Leader: 1  Replicas: 1  Isr: 1  Elr:  LastKnownElr:
  Topic: demo.hello  Partition: 1  Leader: 1  Replicas: 1  Isr: 1  ...
  Topic: demo.hello  Partition: 2  Leader: 1  Replicas: 1  Isr: 1  ...
```
Đọc: mỗi partition có `Leader: 1` (broker id 1), `Replicas: 1` (chỉ một bản), `Isr: 1` (in-sync replicas: danh sách bản sao đang theo kịp leader).

**Xác nhận KRaft (không có ZooKeeper):**

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
```
Kết quả có `LeaderId: 1` và `CurrentVoters: [{"id": 1, "endpoints": ["CONTROLLER://kafka:9093"]}]`.

**Thử hai listener:**

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server kafka:29092 | head -1
```
```
kafka:29092 (id: 1 rack: null isFenced: false) -> (
```
Lệnh tương tự với `localhost:9092` cũng chạy được (đó là healthcheck ở `docker-compose.yml:27`). Từ máy host, `kafka:29092` thì không dùng được.

**Auto-create đã tắt, RF=3 bị từ chối:**

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic tutor-test --partitions 1 --replication-factor 3
```
```
Error ... InvalidReplicationFactorException: Unable to replicate the partition 3 time(s): The target replication factor of 3 cannot be reached because only 1 broker(s) are registered.
```

Gửi vào topic chưa tồn tại:

```bash
echo x | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic not.exists.topic
```
Bạn sẽ thấy lặp lại `WARN ... {not.exists.topic=UNKNOWN_TOPIC_OR_PARTITION}`, và `kafka-topics.sh --list` sau đó **không** có `not.exists.topic`. (Nhấn Ctrl+C nếu lệnh treo.)

**Offset cuối của mỗi partition:**

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic demo.hello
```
Dạng `demo.hello:0:0`, `demo.hello:1:10`, `demo.hello:2:25` (`topic:partition:log-end-offset`; số cụ thể phụ thuộc bạn đã gửi bao nhiêu message).

**Tour Kafka UI** (<http://localhost:8080>):
1. Menu **Brokers**: thấy 1 broker, KRaft, các listener.
2. **Topics**: danh sách topic; bấm `demo.hello`.
3. Tab **Overview** (số partition, replicas, in-sync), **Messages** (xem message theo từng partition, lọc theo offset/partition/key), **Consumers** (group nào đang đọc topic này), **Settings** (cấu hình topic như `retention.ms`).
4. Menu **Consumers**: danh sách group, trạng thái, **lag** (log-end-offset trừ offset đã commit).
5. Trong Topics có nút **Produce Message** để gõ tay một message (ví dụ để thử poison message ở các phase sau).

## 5. Bài tập

1. Dùng `kafka-topics.sh --create` tạo topic `tutor-lab` với 2 partition, `--describe` xem, rồi xóa bằng `--delete`. Gợi ý: thêm `--bootstrap-server localhost:9092` và `docker compose exec -T kafka ...` như trên. Quan sát nó có xuất hiện trong Kafka UI không.
2. Chạy `make reset`, rồi `make up`, rồi `make topics`. Dữ liệu cũ đâu rồi, và các topic đã trở lại bằng cách nào? Gợi ý: đọc `Makefile` và `scripts/create-topics.sh`. Thử thêm: tạo tay `demo.hello` với 1 partition rồi chạy `./scripts/create-topics.sh`, script báo gì và vì sao (xem `:43-51`)?
3. Giải thích bằng lời của bạn: nếu bỏ listener `INTERNAL` và chỉ để một listener `localhost:9092`, thành phần nào trong stack sẽ hỏng trước, và vì sao dù Kafka UI vẫn "kết nối được" ở bước đầu? Gợi ý: nhớ ba bước kết nối của client và vai trò của advertised listener.
