# Bài 05 – Redis (idempotency, cache) và thông báo realtime (Phase 5)

Bài 03 chặn trùng ở phía **Kafka**. Bài này thêm hai lớp ở hai đầu: **đầu vào HTTP** (Idempotency-Key trong Redis) và **đầu ra cho người dùng** (cache số dư, SignalR đẩy trạng thái realtime). Đọc kèm [ADR 0005](../adr/0005-redis-and-realtime-notifications.md) và phần "Bổ sung" của [ADR 0004](../adr/0004-retry-and-dlq.md).

> Số dòng là của nhánh `phase-5-redis-fe`; nếu lệch, hãy tìm theo tên hàm.

## 1. Đã làm gì

- `POST /api/transfers` bắt buộc header `Idempotency-Key`, chặn request trùng bằng Redis (`src/TransferService/Idempotency/IdempotencyStore.cs`, `Api/TransferEndpoints.cs`).
- `GET /api/accounts/{id}` dùng cache-aside trong Redis, consumer xoá cache sau khi commit (`src/AccountService/Caching/AccountCache.cs`).
- Service mới `NotificationService` (`src/NotificationService`, cổng 5003): consume 4 topic, đẩy qua SignalR hub `/hubs/transfers`.
- Web UI (`web/`) nhận push và gộp với dữ liệu fetch (`web/src/transferMerge.ts`).
- Bài học rút ra: retry topic dùng chung nhiều group cần lọc theo chủ sở hữu (`KafkaRetryWorker`).

## 2. Idempotency-Key: lớp HTTP, khác hẳn lớp Kafka

Có **ba** lớp "chống trùng" trong dự án, mỗi lớp chặn một loại trùng khác nhau:

| Lớp | Chặn cái gì | Ở đâu |
|---|---|---|
| Producer idempotence (`EnableIdempotence`) | Producer retry làm broker ghi một message hai lần **trong một phiên producer** | bài 01 |
| Inbox `processed_messages` | Consumer xử lý **cùng một event** hai lần (redelivery, replay) | bài 03 |
| Idempotency-Key (bài này) | Client gửi lại **cùng một request HTTP** (timeout, bấm hai lần) và tạo ra **hai transfer khác nhau** | `TransferEndpoints.cs` |

Hai lớp đầu không cứu được ca thứ ba: hai request HTTP trùng sinh ra hai `transferId` khác nhau, hai event với `eventId` khác nhau, nên Kafka và inbox coi chúng là hai chuyển tiền hợp lệ. Chỉ có tầng HTTP biết "hai request này là một".

### 2.1 Luồng xử lý (`TransferEndpoints.CreateAsync`)

1. `HashOf(request)` (dòng 78): SHA-256 của `from|to|amount:F2`, nên `100` và `100.00` là cùng một request.
2. `TryBeginAsync` (`IdempotencyStore.cs:75`) chạy `SET idem:transfer:{key} <in-progress> NX EX 86400`. `NX` = chỉ đặt nếu chưa có, nên đúng một request thắng (`Started`). Đây là phép **atomic** do Redis đảm bảo, không cần lock.
3. Thua thì đọc bản ghi cũ và so:

| Tình huống | Kết quả |
|---|---|
| cùng key, cùng hash, đã `completed` | **replay**: trả lại đúng 202 + `transferId` cũ, thêm header `Idempotent-Replayed: true` |
| cùng key, cùng hash, vẫn `in-progress` | **409** (đang xử lý, hoặc crash sau commit) |
| cùng key, khác hash | **422** (client dùng lại key cho request khác: lỗi của client) |

4. Thắng thì ghi transfer + outbox trong một transaction (bài 03), rồi `CompleteAsync` ghi đè claim bằng response để replay.

### 2.2 Fail-closed: Redis chết thì trả 503

`TransferEndpoints.cs:84-91`: nếu Redis lỗi, API trả **503**, không cho chuyển tiền. Lý do: thiếu guard thì không phân biệt được "retry" với "request mới"; để lọt thì có thể chuyển tiền hai lần, mà tiền thật quan trọng hơn tính sẵn sàng. Client retry sau với cùng key là an toàn. Ngược lại `GET` không cần Redis nên vẫn chạy. So sánh với cache (mục 3): cache **fail-open** (Redis chết thì đọc DB), idempotency **fail-closed**. Cùng một Redis nhưng vai trò khác nên chính sách khác.

### 2.3 Vì sao timeout không phải `RedisException`

`RedisFailures.IsRedisFailure` (`TransferService/Idempotency/RedisFailures.cs:13`) liệt kê ba kiểu. Gotcha: `RedisTimeoutException` kế thừa `TimeoutException`, `RedisCommandException` kế thừa `Exception`, **không** phải `RedisException`. Nếu chỉ `catch (RedisException)`, một Redis bị treo (timeout) sẽ bay ra thành 500 thay vì 503 và còn làm sai các nhánh "best-effort" khác. Account Service có bản sao riêng (`AccountService/Caching/RedisFailures.cs`).

### 2.4 Commit mơ hồ: giữ claim

Redis nằm ngoài DB transaction nên "claim -> commit -> complete" không atomic. Cờ `commitAttempted` (dòng 140, 151) và `catch when (!commitAttempted)` (dòng 154) phân biệt:

- Lỗi **trước** `COMMIT`: chắc chắn chưa có transfer, xoá claim (`ReleaseAsync`) để client retry ngay.
- Lỗi **sau** khi đã gửi `COMMIT`: mơ hồ, kết nối có thể đứt *sau khi* Postgres đã commit. Xoá claim lúc này có thể cho retry tạo transfer thứ hai, nên **giữ claim**; client nhận 409 tới khi hết TTL 24 giờ. Thà chậm còn hơn trùng tiền.
- Commit xong nhưng `CompleteAsync` lỗi: transfer đã có, chỉ log Warning và vẫn trả 202; key kẹt `in-progress` (retry nhận 409, không trùng).

Giới hạn thành thật (ghi trong comment `IdempotencyStore`): Redis có thể mất key (không persistence, failover, eviction). Bảo đảm tuyệt đối cần cột unique `transfers.idempotency_key` trong Postgres. Redis ở đây là lớp chắn phía trước, không phải nguồn sự thật.

## 3. Cache-aside cho số dư

`AccountEndpoints.cs` (GET `/{id}`): đọc Redis; trúng thì header `X-Cache: HIT`; trượt thì đọc Postgres, ghi cache (TTL 60 giây), `X-Cache: MISS`.

- **Evict sau khi commit**, không phải trước: `TransferRequestedHandler.cs:116`, `CreditRequestedHandler.cs:100`, `RefundRequestedHandler.cs:91` đều gọi `cache.EvictAsync` sau commit. Nếu xoá trước, một GET chen vào giữa sẽ đọc số dư **cũ** từ DB rồi ghi lại cache, và nó nằm đó cả 60 giây. Vẫn còn cửa sổ nhỏ (GET đọc DB trước commit, SET sau lúc ta xoá), nên TTL ngắn là lưới an toàn.
- `AccountCache` nuốt mọi lỗi Redis (log Warning): một cache lỗi không được làm Kafka handler fail, retry hay vào DLQ.
- **Không bao giờ dùng cache để quyết định về tiền.** Kiểm tra đủ tiền nằm trong `UPDATE ... WHERE balance >= @a` ở Postgres (ADR 0002). Cache chỉ phục vụ UI.

## 4. Notification Service và SignalR

Luồng: event trên Kafka -> `IKafkaHandler` (`NotificationService/Consumers/NotificationHandlers.cs`) -> `TransferNotifier` -> SignalR hub -> trình duyệt.

- **Mỗi topic một consumer group** (`Program.cs:49-52`): `notification-service.account-debited`, `...account-credit-failed`, `...transfer-completed`, `...transfer-failed`. Bốn group độc lập nên không có thứ tự giữa các topic (như bài 02): client có thể thấy `COMPLETED` trước `DEBITED`.
- **`AutoOffsetReset.Latest`** (khác `Earliest` mặc định của dự án): group mới chỉ đọc từ cuối topic, không phát lại hàng nghìn thông báo cũ. **Gotcha**: `AutoOffsetReset` chỉ có tác dụng khi group **chưa có offset đã commit**. Khi đã commit thì lần khởi động sau tiếp tục từ offset đó (event đến lúc service tắt vẫn được đẩy, muộn). Và nếu service dừng *trước khi kịp commit lần nào*, lần sau vẫn là "chưa có offset" nên các event xảy ra ở giữa bị bỏ qua. Với thông báo thì chấp nhận được; với Account/Transfer Service thì mất tiền, nên họ giữ `Earliest`.
- **Không cần inbox**: không có DB để ghi, và push trùng vô hại vì UI khoá theo `transferId` và chỉ hiện trạng thái mới nhất (ADR 0003, vấn đề mở 8). Quy tắc: inbox cần khi xử lý có **tác dụng phụ không đảo được** (đổi số dư); đẩy một trạng thái thì lặp lại cũng như một.

## 5. Bài học: retry topic dùng chung nhiều group

`account.debited` được đọc bởi `transfer-service` **và** `notification-service`; cả hai cùng dùng `account.debited.retry`. Khi một group lỗi, copy vào retry topic sẽ bị worker retry của **mọi** group đọc thấy. Không lọc thì group kia xử lý một message không phải của nó.

`KafkaWorkerBase.cs:203-208` ghi header `x-consumer-group` (group chính) một lần khi message rời topic gốc. `KafkaRetryWorker.ProcessAsync` (dòng 138-145) so header với `Registration.MainGroupId`; khác thì **commit và bỏ qua**. Thiếu header thì coi là của mình (log Warning).

**Vì sao lọc phải chạy trước bước chờ `not-before`** (dòng 138 trước dòng 153): bước chờ gọi `PauseUntil` để tạm dừng cả partition. Nếu kiểm tra thời gian trước, một copy của group khác với `not-before` ở 2 phút sau sẽ khiến worker của ta **dừng partition 2 phút vì một message không phải của mình**, chặn cả các copy của chính ta nằm phía sau. Phương án khác: một retry topic riêng cho mỗi group (`<group>.<t>.retry`) không cần lọc nhưng nhân số topic.

## 6. UI: push và fetch có thể đến sai thứ tự

UI nhận trạng thái từ hai nguồn (SignalR push từ Notification Service; fetch HTTP từ Transfer Service), hai service khác nhau, đồng hồ khác nhau, và các push còn đi qua 4 consumer độc lập. Dùng "cái đến sau thắng" sẽ làm `COMPLETED` bị đè lại thành `DEBITED`.

`web/src/transferMerge.ts` dùng **rank**: `PENDING 0 < DEBITED 1 < REFUNDING 2 < COMPLETED = FAILED 3`. `shouldApply`: trạng thái cuối (rank 3) không bao giờ bị ghi đè; rank cao hơn thắng, thấp hơn không bao giờ thắng; chỉ khi **cùng rank** mới so `updatedAt` (vì khác đồng hồ nên chỉ làm tie-breaker). Cùng một quy tắc cho cả push và fetch. Đây là cùng ý với state machine ở bài 02 nhưng đặt ở phía client.

## 7. Tự kiểm chứng

Chuẩn bị: `make up`, chạy `TransferService` (5001), `AccountService` (5002), `NotificationService` (5003). Alice `11111111-1111-1111-1111-111111111111`, Bob `22222222-2222-2222-2222-222222222222`.

**a. Idempotency: replay, 409/422**

```bash
BODY='{"fromAccountId":"11111111-1111-1111-1111-111111111111","toAccountId":"22222222-2222-2222-2222-222222222222","amount":10.00}'
for i in 1 2; do
  curl -si -X POST localhost:5001/api/transfers -H 'Content-Type: application/json' -H 'Idempotency-Key: demo-1' -d "$BODY" | grep -iE "^HTTP|Idempotent-Replayed|transferId"
done
```
Kỳ vọng: lần 1 `202`; lần 2 `202` + `Idempotent-Replayed: true` + **cùng** `transferId`. Số dư Alice chỉ giảm 10 một lần.

Đổi `amount` thành `20.00` nhưng giữ `demo-1`: kỳ vọng `422`. Bỏ header: `400` (validation).

Xem key trong Redis: `docker exec tm-redis redis-cli GET idem:transfer:demo-1` và `TTL idem:transfer:demo-1` (khoảng 86400).

**b. Fail-closed 503**

```bash
docker stop tm-redis
curl -si -X POST localhost:5001/api/transfers -H 'Content-Type: application/json' -H 'Idempotency-Key: demo-2' -d "$BODY" | head -1   # 503
curl -si localhost:5001/api/transfers | head -1                                                                       # 200: GET không cần Redis
docker start tm-redis
```
Gửi lại `demo-2`: `202`. Có thể lần đầu sau khi bật lại Redis phải chờ vài giây để client reconnect.

**c. Cache HIT/MISS**

```bash
curl -si localhost:5002/api/accounts/11111111-1111-1111-1111-111111111111 | grep -iE "X-Cache|balance"   # MISS
curl -si localhost:5002/api/accounts/11111111-1111-1111-1111-111111111111 | grep -iE "X-Cache|balance"   # HIT
```
Tạo một transfer từ Alice (lệnh ở mục a, key mới), chờ vài giây, GET lại: `MISS` với số dư mới (consumer đã evict), rồi `HIT`. Dùng `docker exec tm-redis redis-cli TTL account:11111111-1111-1111-1111-111111111111` (tối đa 60). Khi `docker stop tm-redis`, GET account vẫn `200` (fail-open).

**d. Consumer group của notification và `Latest`**

```bash
docker exec tm-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list | grep notification
docker exec tm-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group notification-service.transfer-completed
```
Kỳ vọng: bốn group (và các group `.retry` đi kèm); `LAG` bằng 0 khi đang chạy. Mở Kafka UI (localhost:8080), tab Consumers để xem cùng thông tin. Trang web (hoặc client SignalR bất kỳ nối `/hubs/transfers`) phải thấy trạng thái nhảy `DEBITED` rồi `COMPLETED` không cần F5.

## 8. Bài tập

1. **Race trong cùng key.** Chạy hai `curl` song song (dùng `&`) cùng key và cùng body. Một cái `202`, cái kia có thể `202` replay hoặc `409`. Giải thích vì sao tuỳ thời điểm, và vì sao chắc chắn chỉ có một transfer trong `GET /api/transfers`. Gợi ý: `NX` và trạng thái `in-progress` vs `completed`.
2. **Gotcha `Latest`.** Dừng `NotificationService`, tạo vài transfer, bật lại: chuyện gì xảy ra với các push (xem `LAG` trước và sau)? Rồi thử với group mới: `kafka-consumer-groups.sh --reset-offsets` hoặc đổi tên group qua `ConsumerGroupNames`. Gợi ý: group đã có offset đã commit hay chưa?
3. **Retry topic dùng chung.** Làm `notification-service` ném lỗi tạm thời cho `account.debited` (ví dụ thêm throw tạm trong handler) và quan sát `account.debited.retry` trên Kafka UI: header `x-consumer-group` là gì? Log Debug của worker `transfer-service` nói gì? Điều gì xảy ra nếu bỏ bước lọc ở `KafkaRetryWorker`? Gợi ý: thử đảo thứ tự hai bước 1 và 2 trong `ProcessAsync` và tìm hiểu hệ quả với `PauseUntil`.
