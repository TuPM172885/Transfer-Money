# Transfer Money

Dự án nhỏ để học **Apache Kafka**: app chuyển tiền giữa các tài khoản theo kiến trúc event-driven (saga, outbox, idempotent consumer).

- Backend: .NET 10
- Frontend: React + Vite
- Database: PostgreSQL
- Cache: Redis
- Message broker: Apache Kafka (KRaft)

Toàn bộ chạy ở local.

## Bắt đầu nhanh

```bash
make up                                      # Kafka, Kafka UI, Postgres, Redis + topic
dotnet build TransferMoney.slnx
dotnet run --project src/TransferService     # :5001
dotnet run --project src/AccountService      # :5002
dotnet run --project src/NotificationService # :5003
cd web && npm install && npm run dev         # http://localhost:5173
```

## Tài liệu

- **[Hướng dẫn sử dụng](docs/HUONG-DAN-SU-DUNG.md)**: cài đặt, chạy, giao diện web, API, Kafka UI, DLQ replay, test, thí nghiệm, xử lý sự cố.
- [Kế hoạch](docs/PLAN.md) và [ADR](docs/adr/): thiết kế và các quyết định kiến trúc.
- [Bài học Kafka](docs/learning/README.md): 7 bài từ hạ tầng đến thí nghiệm.
- [Kết quả thí nghiệm](docs/experiments.md).
