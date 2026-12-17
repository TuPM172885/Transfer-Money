# Bài 01 – Hello Kafka: producer và consumer (Phase 1)

## 1. Đã làm gì

- `src/Shared/Kafka/`: cấu hình Kafka dùng chung (`KafkaOptions`, `KafkaConfigFactory`) với các mặc định an toàn cho cả dự án.
- `src/Shared/Contracts/`: tên topic (`Topics`), `HelloMessage`, `EventSerializer`, các event của saga.
- `samples/HelloKafka.Producer`: gửi N message lên topic `demo.hello`, in ra `key -> partition, offset`.
- `samples/HelloKafka.Consumer`: đọc `demo.hello` trong một consumer group, commit thủ công sau mỗi message, in sự kiện rebalance.

Hai app này là "sân tập": mọi thứ học ở đây được dùng lại nguyên si trong Account Service và Transfer Service ở các phase sau.

## 2. Khái niệm Kafka

### 2.1 Producer: key quyết định partition
Producer tạo ở `samples/HelloKafka.Producer/Program.cs:58`, kiểu `ProducerBuilder<string?, byte[]>`: key là chuỗi (có thể null), value là mảng byte (JSON UTF-8 của `HelloMessage`, tạo ở dòng 76 bằng `EventSerializer.SerializeMessage`).

Mỗi message gửi ở dòng 73-77. Key lấy ở dòng 66: mặc định `user-0, user-1, user-2, user-0, ...` (`i % 3`).

Quy tắc: **cùng key thì cùng partition**. Client tính `murmur2(key) % số_partition` (thuật toán cấu hình ở `src/Shared/Kafka/KafkaConfigFactory.cs:32`, xem bên dưới). Hệ quả: mọi message của một key được ghi tuần tự vào một partition, nên giữ nguyên thứ tự. Dự án dựa vào đây: key = `fromAccountId` nghĩa là mọi lệnh trừ tiền của một tài khoản đi vào cùng partition và được xử lý lần lượt (xem `docs/adr/0001-event-contracts.md`, mục 3).

**Vì sao hai key khác nhau có thể cùng partition?** Hash chỉ đảm bảo "cùng key thì cùng partition", không đảm bảo "khác key thì khác partition". Chỉ có 3 partition, nên với vài key khác nhau, va chạm là chuyện bình thường. Trong lần chạy bên dưới `user-1` và `user-2` đều vào partition 2, `user-0` vào partition 1 (còn `alice` vào partition 0). Key quyết định *thứ tự*, không cam kết *chia đều tải*. Chọn key có nhiều giá trị khác nhau (như accountId) thì tải mới đều.

Hai điểm tinh tế:
- Thuật toán hash do **client** quyết định, và đây là một cái bẫy thật. Client Java (và Kafka Streams, Kafka UI) dùng **murmur2**; librdkafka, nền của Confluent.Kafka, mặc định dùng `consistent_random` (**CRC32**). Cùng key `user-0` với 3 partition: producer Java đặt vào một partition, producer .NET mặc định đặt vào partition khác. Nếu hai service viết bằng hai ngôn ngữ cùng ghi một topic theo key, các message của cùng một key bị tách làm hai partition và **mất thứ tự theo key**; Kafka UI cũng sẽ "đặt sai chỗ" message bạn gõ tay. Vì vậy producer của dự án đặt `Partitioner = Partitioner.Murmur2Random` (`KafkaConfigFactory.cs:32`): murmur2 cho message có key (giống Java), còn message không key thì chọn partition ngẫu nhiên. Đây là cấu hình dễ quên nhất khi dùng Confluent.Kafka.
- Đổi số partition của topic sau này thì `hash % N` đổi, key cũ có thể chuyển partition và thứ tự cũ bị phá. Vì vậy chọn số partition trước khi dùng.

Key `null` (`--no-key`): client tự chọn partition (ngẫu nhiên, có thể "dính" vào một partition cho cả một lô rồi mới đổi), nên kết quả mỗi lần chạy một khác. Không có key thì **không có thứ tự theo đối tượng nào cả**.

### 2.2 Acks=All và idempotent producer
`src/Shared/Kafka/KafkaConfigFactory.cs:20` (`Acks = Acks.All`) và `:25` (`EnableIdempotence = true`).

- **Acks** là mức xác nhận producer đòi từ broker: `None` (gửi rồi quên), `Leader` (leader ghi là báo xong), `All` (mọi bản sao đang đồng bộ, ISR, đều ghi xong). `All` chậm hơn một chút nhưng message đã được xác nhận thì sống sót khi leader chết. Với tiền thì không chọn mức yếu hơn. (Local chỉ có 1 broker nên `All` và `Leader` chưa khác nhau về thực tế, xem bài 00.)
- **Idempotent producer**: producer đánh số thứ tự cho từng message theo partition; nếu broker nhận lại một message có số đã ghi (do retry nội bộ khi ack bị mất), nó loại bỏ bản trùng. Nhờ vậy retry không tạo bản sao và không đảo thứ tự trong partition. Bật idempotence yêu cầu `Acks=All`.
- Giới hạn: idempotence chỉ chống trùng do **retry nội bộ của một phiên producer**. Nếu ứng dụng tự gọi `ProduceAsync` hai lần với cùng nội dung, hoặc tiến trình khởi động lại rồi gửi lại, broker coi là hai message khác nhau. Đó là lý do ADR 0001 mục 4 thêm `eventId` + bảng `processed_messages` ở phía consumer.

**Thông điệp `Failed to acquire idempotence PID ... Coordinator load in progress: retrying`**: để idempotent, producer phải xin một **producer id (PID)** từ broker. Ngay sau khi broker mới khởi động, thành phần quản lý transaction/PID còn đang nạp, nên librdkafka log dòng này và tự retry. Đây là cảnh báo vô hại, không phải lỗi, và gần như chỉ thấy ở lần chạy đầu trên broker mới (xem `samples/README.md`). Nếu nó không biến mất, hãy kiểm tra broker có healthy không (và `KAFKA_TRANSACTION_STATE_LOG_*` ở `docker-compose.yml:20-21` đã hạ RF xuống 1 chưa, vì với 1 broker mà RF=3 thì không bao giờ nạp xong).

`ProduceAsync` (dòng 73) hoàn thành khi broker đã xác nhận, nên kết quả `result.Partition` và `result.Offset` (dòng 79) là vị trí thật của message. Cuối chương trình `producer.Flush` (dòng 88) chờ hàng đợi nội bộ trống trước khi thoát.

### 2.3 Consumer group và offset
Consumer tạo ở `samples/HelloKafka.Consumer/Program.cs:55` rồi `Subscribe` ở dòng 69.

- **Consumer group** (`GroupId`, dòng 40 và 43): các consumer cùng group *chia nhau* partition của topic; mỗi partition tại một thời điểm chỉ do **một** consumer trong group đọc. Hai group khác nhau thì mỗi group đọc đủ toàn bộ message, độc lập với nhau. Số partition là trần song song của một group: 4 consumer cho 3 partition thì một consumer ngồi không.
- **Offset**: vị trí của message trong partition. Group lưu "offset tiếp theo cần đọc" cho từng partition vào topic nội bộ `__consumer_offsets`. Lần sau khởi động cùng group, nó đọc tiếp từ đó.
- **`AutoOffsetReset = Earliest`** (`KafkaConfigFactory.cs:62`): chỉ có tác dụng khi group **chưa có offset đã commit** cho partition đó; khi đó đọc từ đầu. `Latest` sẽ bỏ qua mọi message đã có. Khi group đã có offset thì tùy chọn này bị bỏ qua.

### 2.4 Commit thủ công và at-least-once
- `EnableAutoCommit = false` (`KafkaConfigFactory.cs:58`) và `consumer.Commit(result)` ở `samples/HelloKafka.Consumer/Program.cs:125`, **sau khi** đã xử lý message (dòng 97-118).
- Auto-commit: client tự commit định kỳ ở nền (mặc định mỗi 5 giây), không biết bạn xử lý xong hay chưa. Nếu nó commit offset rồi tiến trình chết trước khi ghi DB, message **mất** (at-most-once cho phần xử lý).
- Commit sau xử lý: nếu chết giữa chừng (sau khi xử lý, trước khi commit), khởi động lại sẽ đọc lại message đó, nên **có thể xử lý hai lần nhưng không mất**: **at-least-once**.
- `Commit(result)` lưu `offset + 1`, tức "message kế tiếp tôi muốn đọc".

Trực giác quan trọng: Kafka không cho "exactly-once" miễn phí giữa hệ thống ngoài (Postgres) và Kafka. Thực tế ta chọn at-least-once rồi làm phía xử lý **idempotent** (xử lý hai lần cho kết quả như một lần): đó là việc của `processed_messages` ở phase 3. Tiền không được mất, và trừ hai lần cũng không được, nên cần cả hai nửa.

Mỗi message commit một lần là chậm (một round-trip mỗi message), nhưng đơn giản và chấp nhận được cho dự án học. Production thường commit theo lô.

### 2.5 Rebalance
Khi một consumer vào/ra group, hoặc partition thay đổi, broker (group coordinator) **phân chia lại partition** giữa các thành viên. Ba handler ở `Program.cs:57-65`:
- `SetPartitionsAssignedHandler` (dòng 57): nhận partition (lúc khởi động và sau mỗi rebalance).
- `SetPartitionsRevokedHandler` (dòng 61): sắp bị lấy bớt partition. Đây là chỗ để commit nốt việc dở; ở đây không cần vì ta commit sau từng message.
- `SetPartitionsLostHandler` (dòng 64): mất partition mà không kịp revoke (ví dụ treo quá session timeout). Lúc này commit sẽ thất bại, partition đã thuộc consumer khác.

Rebalance là lúc consumer tạm ngừng đọc, nên đây cũng là nguồn gốc của trùng message: consumer cũ đang xử lý dở dang thì partition đã sang consumer mới.

`Close()` ở dòng 144 (trong `finally`) khiến consumer **rời group ngay**, các consumer còn lại nhận lại partition tức thì. Nếu process bị kill thô bạo không gọi `Close()`, group phải chờ hết session timeout (khoảng 45 giây, theo comment dòng 141-142) mới phát hiện và rebalance. Tín hiệu SIGINT/SIGTERM được bắt ở dòng 45-53 để làm việc này.

### 2.6 Consumer sống sót khi thiếu topic
Compose tắt auto-create (`KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"`, `docker-compose.yml:18`, xem bài 00), nên nếu bạn chạy consumer trước khi topic `demo.hello` được tạo, broker **không** tự tạo nó mà trả lỗi `UnknownTopicOrPart`. Librdkafka báo lỗi này dưới dạng `ConsumeException` **không fatal** (`IsFatal == false`): consumer vẫn khỏe, chỉ là chưa có gì để đọc. Vòng lặp xử lý nó ở `Program.cs:83-95`: in lỗi kèm gợi ý chạy `make up`, đợi 2 giây (dòng 93) rồi `continue` để thử lại, nên khi topic xuất hiện consumer tự đọc được mà không cần khởi động lại. Chỉ lỗi **fatal** mới rơi xuống `catch (ConsumeException)` ở dòng 132, thoát với mã 1 vì instance consumer đã hỏng và phải tạo lại. Trước khi sửa, một lỗi non-fatal bị coi như lỗi chết và làm sập cả chương trình; bài học: phân biệt lỗi tạm thời (retry) và lỗi vĩnh viễn (dừng).

Cùng khối code còn có một nhánh gọn: message có `Value == null` là **tombstone** (dấu xóa một key trong topic compacted), nên được in ra thay vì cố parse JSON (dòng 99-103).

### 2.7 Thứ tự chỉ nằm trong một partition
Kafka đảm bảo thứ tự **trong một partition**, không đảm bảo giữa các partition hay giữa các topic. Trong lần chạy thật dưới đây, consumer in ra các message `user-0`/`user-1` theo đúng thứ tự gửi (cùng partition 2), nhưng `user-2` nằm ở partition 1 nên thứ tự so với chúng không xác định. Với 3 partition và một consumer, nó đọc xen kẽ các partition. Đây là lý do dự án chọn key cẩn thận (ADR 0001, mục 3) và chấp nhận thứ tự lệch giữa các topic khác nhau (ADR mục 1).

#### Thứ tự chỉ đảm bảo trong một partition của MỘT topic
Bản đầu của kế hoạch tưởng rằng key = `accountId` là đủ để mọi thay đổi số dư của một tài khoản chạy tuần tự. **Sai**, và `docs/adr/0002-balance-concurrency.md` sửa lại: số dư tài khoản X bị đổi từ ba topic khác nhau: trừ tiền (`transfer.requested`, key `fromAccountId`), cộng tiền (`account.credit-requested`, key `toAccountId`), hoàn tiền (`account.refund-requested`, key `fromAccountId`). Ba topic có partition và consumer riêng, nên một lệnh trừ và một lệnh cộng cho cùng X **vẫn có thể chạy song song**. Ngay trong một topic, khi rebalance, consumer cũ có thể còn đang xử lý dở trong lúc consumer mới đã nhận partition ("zombie").

Hệ quả: key chỉ cho thứ tự *trong một partition*; tính đúng của số dư phải do **database** bảo đảm, bằng một câu `UPDATE ... SET balance = balance - @amount WHERE id = @id AND balance >= @amount` nguyên tử (không đọc số dư ra C# rồi ghi lại, vì sẽ bị lost update). Phần này sẽ được đào sâu ở các bài về Account Service.

## 3. Vì sao làm như vậy

| Quyết định | Nếu làm khác thì sao |
|---|---|
| Key = id tài khoản/transfer | Không key: các lệnh của cùng một tài khoản rải ra nhiều partition, hai lệnh trừ tiền có thể chạy song song và đọc cùng số dư (race, âm tiền). |
| `Acks=All` | `Leader`/`None`: message "đã gửi thành công" vẫn có thể mất khi broker chết. |
| `EnableIdempotence` | Retry của client có thể tạo message trùng hoặc đảo thứ tự trong partition. |
| `EnableAutoCommit=false`, commit sau xử lý | Auto-commit có thể commit offset của message chưa xử lý xong: crash là mất lệnh chuyển tiền. |
| At-least-once + idempotent consumer | Muốn "exactly-once" thật giữa Kafka và Postgres thì phức tạp hơn nhiều (transaction, outbox); at-least-once + khử trùng là cách thực dụng nhất. |
| Cấu hình tập trung trong `KafkaConfigFactory` | Mỗi service tự cấu hình, dễ quên một cờ và tạo ra service không an toàn mà không ai hay. |

## 4. Tự kiểm chứng

Chuẩn bị: `make up`, `dotnet build TransferMoney.slnx`. Partition và offset dưới đây tính theo murmur2 với topic `demo.hello` có 3 partition và **còn trống**. Message cũ trong `demo.hello` có thể đã được đặt bằng CRC32 (trước khi đổi sang `Murmur2Random`), nên để demo sạch và khớp số liệu, chạy `make reset && make up` trước (lưu ý: xóa toàn bộ dữ liệu của stack). Nếu topic có sẵn message, offset sẽ lớn hơn; nếu số partition khác 3, partition cũng khác.

**a) Key và partition**

```bash
dotnet run --project samples/HelloKafka.Producer -- --count 6
```
```
Producing 6 message(s) to 'demo.hello' on localhost:9092 (key mode: user-(i % 3))

seq=0   key=user-0   -> partition=1 offset=0
seq=1   key=user-1   -> partition=2 offset=0
seq=2   key=user-2   -> partition=2 offset=1
seq=3   key=user-0   -> partition=1 offset=1
seq=4   key=user-1   -> partition=2 offset=2
seq=5   key=user-2   -> partition=2 offset=3
```
Đọc: `user-0` luôn vào partition 1, `user-1` và `user-2` luôn vào partition 2 (va chạm hash); partition 0 chưa nhận gì. Offset tăng dần trong từng partition.

```bash
dotnet run --project samples/HelloKafka.Producer -- --count 4 --no-key
```
Các message `key=<null>` được client tự chọn partition (ngẫu nhiên, có thể dính theo lô), nên kết quả khác nhau giữa các lần chạy; không có thứ tự theo key nào. Lưu ý lệnh này làm offset các partition lệch khỏi số liệu ở các ví dụ sau, hãy chạy nó sau cùng nếu muốn khớp số.

```bash
dotnet run --project samples/HelloKafka.Producer -- --count 3 --key alice
```
Ba message cùng `key=alice` vào cùng một partition: với murmur2 và 3 partition là partition 0, offset 0..2 (nếu partition 0 còn trống).

**b) Consumer, commit và offset**

```bash
timeout 15 dotnet run --project samples/HelloKafka.Consumer -- --group tutor-lesson
```
```
Consuming 'demo.hello' on localhost:9092 as group 'tutor-lesson'. Ctrl+C to stop.
[rebalance] ASSIGNED: partitions [0, 1, 2]
partition=1 offset=0    key=user-0   value=#0 "Hello Kafka #0" sentAt=...
partition=1 offset=1    key=user-0   value=#3 "Hello Kafka #3" sentAt=...
partition=2 offset=0    key=user-1   value=#1 "Hello Kafka #1" sentAt=...
...
```
Group mới nên `AutoOffsetReset=Earliest` đọc từ offset 0. Thứ tự giữa các partition không xác định, chỉ thứ tự trong từng partition là cố định. Dùng `timeout 15` để dừng (hoặc Ctrl+C). Xem offset đã commit:

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group tutor-lesson
```
```
Consumer group 'tutor-lesson' has no active members.

GROUP         TOPIC       PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  ...
tutor-lesson  demo.hello  1          2               2               0
tutor-lesson  demo.hello  2          4               4               0
```
(Số liệu ứng với việc chỉ mới chạy lệnh producer đầu tiên, 6 message.)
`CURRENT-OFFSET` là offset đã commit (= offset cuối + 1), `LAG = LOG-END-OFFSET - CURRENT-OFFSET`. Partition 0 không xuất hiện vì lúc này chưa có message nào (và vì thế chưa có offset để commit). Chạy lại đúng lệnh trên: không in lại message cũ nào, vì group đã commit hết.

Ghi chú: khi dừng bằng `timeout` đi qua `dotnet run`, tín hiệu có thể không tới tiến trình con một cách sạch sẽ; dùng Ctrl+C trong terminal để thấy dòng `Closing consumer (leaving the group)...`.

**c) Hai consumer cùng group, rebalance**

Terminal 1 và 2 (chạy theo thứ tự):

```bash
dotnet run --project samples/HelloKafka.Consumer -- --group tutor-rebalance
```
Terminal 1 in `ASSIGNED: partitions [0, 1, 2]`. Khi terminal 2 vào, terminal 1 in `REVOKED` rồi `ASSIGNED` với một phần partition, terminal 2 nhận phần còn lại (cách chia cụ thể do assignor quyết định). Chạy producer ở terminal 3 và xem mỗi message chỉ hiện ở một trong hai. Ctrl+C terminal 2: terminal 1 lại nhận đủ `[0, 1, 2]`. Khi xong, dọn group: `kafka-consumer-groups.sh --delete --group tutor-rebalance` (cần không còn consumer chạy).

**d) Kafka UI**: <http://localhost:8080> → Topics → `demo.hello` → Messages: lọc theo từng partition và xem key/offset khớp với output của producer. Menu Consumers → `tutor-lesson` xem lag.

**d2) Consumer khi thiếu topic** (chỉ làm trên stack thử nghiệm của bạn): xóa topic rồi chạy consumer:

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic demo.hello
dotnet run --project samples/HelloKafka.Consumer -- --group tutor-missing
```
Consumer không sập mà in lặp `[consume error] UnknownTopicOrPart: ...` kèm gợi ý, mỗi 2 giây. Chạy `./scripts/create-topics.sh` ở terminal khác: consumer tự đọc được khi topic xuất hiện. (Nếu bạn làm các bước này, các ví dụ số liệu phía trên không còn khớp cho đến khi `make reset && make up`.)

**e) Replay**: reset offset (group phải không có consumer đang chạy):

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --group tutor-lesson --topic demo.hello \
  --reset-offsets --to-earliest --execute
```
Chạy lại consumer: nó đọc lại toàn bộ message từ đầu.

## 5. Bài tập

1. **Giả lập crash**: sửa tạm `samples/HelloKafka.Consumer/Program.cs` để ném `Environment.Exit(1)` ngay *trước* `consumer.Commit(result)` ở message có offset chẵn (hoặc đơn giản comment dòng Commit). Chạy consumer với group mới, rồi chạy lại. Điều gì xảy ra với các message đã in? Đây có phải at-least-once không? Gợi ý: so sánh `CURRENT-OFFSET` của `kafka-consumer-groups.sh --describe` với số message bạn thấy đã in. Nhớ hoàn tác chỉnh sửa khi xong.
2. **Va chạm key**: viết (hoặc dùng `--key`) thử với khoảng 10 key khác nhau, ghi lại key nào vào partition nào. Có key nào va chạm không? Đối chiếu với Kafka UI: thử gõ tay một message với key `user-0` ở nút Produce Message, nó có vào đúng partition 1 như producer .NET không (và nếu producer .NET dùng CRC32 mặc định thì sao)? Nếu tăng số partition của `demo.hello` lên 6 (`kafka-topics.sh --alter --partitions 6`), các key cũ có còn vào cùng partition như trước không? Gợi ý: xem mục 2.1 về `hash % N`; nhớ quay lại xem thứ tự của các message cũ đã bị ảnh hưởng thế nào. Chỉ làm trên topic thử nghiệm của bạn, đừng alter các topic nghiệp vụ.
3. **Auto-commit vs manual**: đọc lại comment ở `KafkaConfigFactory.cs:55-58`. Hãy tự nghĩ một kịch bản cụ thể với ba bước (nhận message, trừ tiền trong DB, commit) trong đó auto-commit làm mất một lệnh trừ tiền, và một kịch bản mà manual commit làm trừ tiền hai lần. Với kịch bản thứ hai, cơ chế nào ở phase 3 sẽ chặn? Gợi ý: ADR 0001 mục 4.
