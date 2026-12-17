# Shared/Kafka – các khối dựng Kafka dùng chung

Các service (Transfer, Account, Notification) dùng chung phần này để gửi và nhận event. Cấu hình mặc định (idempotence, `Acks=All`, commit thủ công) nằm ở `KafkaConfigFactory`, nên không service nào phải tự dựng `ProducerConfig`/`ConsumerConfig`.

| Thành phần | Việc |
|---|---|
| `KafkaOptions`, `AddKafkaOptions(config)` | Đọc section `Kafka` trong `appsettings.json` |
| `IEventPublisher` / `KafkaEventPublisher` | Gửi một `IntegrationEvent` lên đúng topic của nó, chờ broker xác nhận |
| `KafkaConsumerWorker<TEvent>` | `BackgroundService` đọc một topic, commit offset sau khi xử lý xong |
| `AddKafkaPublisher()`, `AddKafkaConsumer<TWorker>()` | Đăng ký vào DI |

## Đăng ký trong `Program.cs`

```csharp
builder.Services.AddKafkaOptions(builder.Configuration); // bắt buộc, gọi trước
builder.Services.AddKafkaPublisher();                    // IEventPublisher (singleton, 1 producer/process)
builder.Services.AddKafkaConsumer<TransferRequestedConsumer>(); // mỗi worker một dòng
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
public sealed class TransferRequestedConsumer(
    IServiceScopeFactory scopeFactory,
    IOptions<KafkaOptions> options,
    ILogger<TransferRequestedConsumer> logger)
    : KafkaConsumerWorker<TransferRequested>(
        Topics.TransferRequested, // topic
        // group id "account-service.transfer-requested": một group cho mỗi (service, topic),
        // mọi instance của service dùng chung tên này
        ConsumerGroupNames.For("account-service", Topics.TransferRequested),
        scopeFactory, options.Value, logger)
{
    protected override async Task HandleAsync(
        TransferRequested evt,
        ConsumeResult<string, byte[]> raw,   // key, header, partition, offset
        IServiceProvider services,           // scope riêng cho message này
        CancellationToken ct)
    {
        var db = services.GetRequiredService<AccountDbContext>();
        var publisher = services.GetRequiredService<IEventPublisher>();
        // ... UPDATE có điều kiện (ADR 0002), SaveChanges, rồi publish event kết quả
    }
}
```

Worker làm gì với mỗi message:

| Tình huống | Hành vi |
|---|---|
| `HandleAsync` chạy xong | Commit offset (at-least-once: chết trước commit thì message được đọc lại) |
| `HandleAsync` ném exception | Không commit, `Seek` về đúng offset đó, chờ 1s → 2s → 5s (tối đa) rồi thử lại, mãi mãi. Trong lúc chờ, cả consumer dừng. Giai đoạn 4 thay bằng retry topic + DLQ |
| Payload không deserialize được (`JsonException`, `UnknownEventTypeException`) | Poison message: log Error rồi commit (bỏ qua). Giai đoạn 4: gửi vào DLQ |
| `ConsumeException` không fatal (ví dụ topic chưa tạo) | Log Warning, chờ 1s, đọc tiếp |
| `ConsumeException` fatal | Log Critical, ném ra ngoài → host dừng |
| App tắt | `Close()` consumer để rời group ngay, các instance khác nhận partition luôn |

Lưu ý khi viết handler:

- Mỗi message (và mỗi lần retry) có **một DI scope mới**: resolve `DbContext` từ `services`, không inject `DbContext` vào constructor của worker (worker là singleton).
- Handler phải chịu được việc nhận trùng (at-least-once): gọi `IInbox.TryMarkProcessedAsync(evt.EventId, GroupId, ct)` (`src/Shared/Inbox/`) trong cùng transaction với thay đổi nghiệp vụ.
- Muốn đổi thời gian chờ retry: override `GetRetryDelay(int attempt)`.
- `Logger` (protected) dùng được trong handler; mọi log trong lúc xử lý tự có `Topic`, `Partition`, `Offset`.
