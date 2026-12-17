# Shared/Kafka – các khối dựng Kafka dùng chung

Các service (Transfer, Account, Notification) dùng chung phần này để gửi và nhận event. Cấu hình mặc định (idempotence, `Acks=All`, commit thủ công) nằm ở `KafkaConfigFactory`, nên không service nào phải tự dựng `ProducerConfig`/`ConsumerConfig`.

| Thành phần | Việc |
|---|---|
| `KafkaOptions`, `AddKafkaOptions(config)` | Đọc section `Kafka` trong `appsettings.json` |
| `IEventPublisher` / `KafkaEventPublisher` | Gửi một `IntegrationEvent` lên đúng topic của nó, chờ broker xác nhận |
| `IKafkaHandler<TEvent>` | Logic nghiệp vụ cho một loại event (scoped, mỗi message một instance) |
| `KafkaConsumerWorker<TEvent>` | `BackgroundService` đọc topic gốc, commit offset sau khi xử lý xong, lỗi thì retry tại chỗ → `.retry` / `.dlq` |
| `KafkaRetryWorker<TEvent>` | `BackgroundService` đọc `<topic>.retry`, chờ tới `x-retry-not-before` (pause partition), gọi **cùng handler** |
| `KafkaRetryOptions` (`Kafka:Retry`) | Số lần thử tại chỗ và delay từng vòng retry (ADR 0004) |
| `AddKafkaPublisher()`, `AddKafkaConsumer<TEvent, THandler>(service)` | Đăng ký vào DI |

## Đăng ký trong `Program.cs`

```csharp
builder.Services.AddKafkaOptions(builder.Configuration); // bắt buộc, gọi trước
builder.Services.AddKafkaPublisher();                    // IEventPublisher (singleton, 1 producer/process)
// mỗi topic một dòng: worker topic gốc + worker retry topic, dùng chung handler
builder.Services.AddKafkaConsumer<TransferRequested, TransferRequestedHandler>("account-service");
```

## Gửi event

```csharp
app.MapPost("/demo", async (IEventPublisher publisher, CancellationToken ct) =>
{
    var evt = new TransferRequested
    {
        CorrelationId = transferId, // = transferId
        FromAccountId = fromId,
        ToAccountId = toId,
        Amount = 100.50m,
    };

    // Topic tự suy ra từ kiểu event (EventTypes.TopicOf), không truyền chuỗi topic.
    // Key theo bảng ở docs/PLAN.md mục 4: transfer.requested -> fromAccountId.
    await publisher.PublishAsync(evt, evt.FromAccountId, ct); // overload Guid -> "D"
});
```

- `PublishAsync` chỉ trả về khi broker đã ghi xong (`Acks=All`). Lỗi gửi ném `ProduceException`.
- Header `eventType` được thêm tự động.
- **Không gọi `PublishAsync` ngay sau khi commit DB ("dual write")**: nếu app chết ở giữa thì DB đã đổi mà event không bao giờ được gửi. Code nghiệp vụ dùng `IOutbox` (`src/Shared/Outbox/`): ghi event vào `outbox_messages` trong cùng transaction, `OutboxPublisher` gửi sau và retry tới khi thành công.

## Nhận event

```csharp
// Scoped: DbContext, IInbox, IOutbox inject thẳng vào constructor (mỗi message một scope mới).
public sealed class TransferRequestedHandler(AccountDbContext db, IInbox inbox, IOutbox outbox)
    : IKafkaHandler<TransferRequested>
{
    public async Task HandleAsync(TransferRequested evt, KafkaMessageContext context, CancellationToken ct)
    {
        await using var tx = await db.Database.BeginTransactionAsync(ct);
        // context.ConsumerGroup = group của consumer CHÍNH, kể cả khi chạy từ retry topic (ADR 0004 mục 5)
        if (!await inbox.TryMarkProcessedAsync(evt.EventId, context.ConsumerGroup, ct)) return;
        // ... UPDATE có điều kiện (ADR 0002), ledger, outbox, commit
    }
}
```

`AddKafkaConsumer<TEvent, THandler>("account-service")` tự suy topic từ `TEvent` (`EventTypes`) và tạo hai consumer:

| Worker | Topic | Group |
|---|---|---|
| `KafkaConsumerWorker<TEvent>` | `transfer.requested` | `account-service.transfer-requested` |
| `KafkaRetryWorker<TEvent>` | `transfer.requested.retry` | `account-service.transfer-requested-retry` |

Worker làm gì với mỗi message (ADR 0004):

| Tình huống | Hành vi |
|---|---|
| Handler chạy xong | Commit offset (at-least-once: chết trước commit thì message được đọc lại) |
| JSON hỏng / `eventType` lạ / handler ném `PoisonMessageException` | Copy sang `<topic>.dlq` (`x-retry-count = 0`), rồi commit |
| Handler ném exception khác | Retry tại chỗ: `Seek` lại + chờ 1 s, 2 s; tối đa `Kafka:Retry:InPlaceAttempts` (3) lần |
| Vẫn lỗi | Copy sang `<topic>.retry` (`x-retry-count = 1`, `x-retry-not-before = now + 5 s`), rồi commit; partition gốc chạy tiếp |
| Retry worker: chưa tới giờ | `Pause` partition + `Seek` về message, `Resume` khi tới giờ; vẫn gọi `Consume()` (timeout ngắn) để còn trong group |
| Retry worker: vòng n lỗi | n < 3 → copy lại `.retry` với n + 1 (delay 30 s, 2 phút); n = 3 → `.dlq` |
| Copy sang `.retry`/`.dlq` không gửi được | Không commit, seek lại, thử lại sau |
| `ConsumeException` không fatal (ví dụ topic chưa tạo) | Log Warning, chờ 1s, đọc tiếp |
| `ConsumeException` fatal | Log Critical, ném ra ngoài → host dừng |
| App tắt | Không commit, không copy; `Close()` consumer để rời group ngay |

Bản copy giữ nguyên byte value, key và header gốc, thêm các header `x-*` (`MessageHeaders`): `x-original-topic/partition/offset`, `x-consumer-group`, `x-retry-count`, `x-retry-not-before`, `x-error`, `x-error-type`. Thứ tự bắt buộc: **đợi broker ack bản copy rồi mới commit offset**.

Rút ngắn delay khi thí nghiệm: `Kafka__Retry__RetryDelays__0=00:00:02` (các phần tử không đặt giữ giá trị mặc định 5 s / 30 s / 2 phút). Xem DLQ và replay: `tools/DlqReplay`.

Lưu ý khi viết handler:

- Handler chịu được việc nhận trùng (at-least-once): gọi `IInbox.TryMarkProcessedAsync(evt.EventId, context.ConsumerGroup, ct)` (`src/Shared/Inbox/`) trong cùng transaction với thay đổi nghiệp vụ.
- Ném exception = rollback cả transaction (kể cả dòng inbox), nên xử lý lại từ retry topic hoặc replay từ DLQ chạy như lần đầu.
- Chỉ dùng `PoisonMessageException` cho message không bao giờ xử lý được; kết quả nghiệp vụ (không đủ tiền...) là event, không phải exception.
- Mọi log trong lúc xử lý tự có `Topic`, `Partition`, `Offset`.
