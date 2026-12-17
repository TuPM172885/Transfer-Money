# CLAUDE.md – Transfer Money

Dự án học Apache Kafka: app chuyển tiền giữa các tài khoản theo kiến trúc event-driven.
Kế hoạch tổng thể: `docs/PLAN.md` (nguồn sự thật về phạm vi và lộ trình).

## Đội ngũ AI

Session chính đóng vai **Tech Lead**: chia việc, điều phối và mở PR. Các agent nằm trong `.claude/agents/`:

| Agent | Phạm vi được sửa |
|---|---|
| `architect` | `docs/`, `src/Shared/Contracts/` |
| `infra-engineer` | `docker-compose.yml`, `infra/`, `scripts/` (trừ `scripts/experiments/`), `Makefile` |
| `backend-engineer` | `src/` |
| `frontend-engineer` | `web/` |
| `qa-engineer` | `tests/`, `scripts/experiments/` |
| `code-reviewer` | chỉ đọc |
| `kafka-tutor` | `docs/learning/` |

Agent **không commit, không push**: Tech Lead làm việc đó sau khi review.

## Quy ước chung

- Ngôn ngữ: code, tên biến, comment, commit message bằng **tiếng Anh**; tài liệu trong `docs/` bằng **tiếng Việt**.
- .NET 10, C# mới nhất, `Nullable` enable, `TreatWarningsAsErrors` trong `Directory.Build.props`.
- Kafka client: **`Confluent.Kafka`** trực tiếp. Không dùng MassTransit, Wolverine hay thư viện bọc Kafka khác.
- DB: EF Core + Npgsql. Mỗi service một database (`transfer_db`, `account_db`).
- Tiền: kiểu `decimal` trong C#, `numeric(18,2)` trong Postgres. Không bao giờ dùng `double`.
- Event: JSON (System.Text.Json, camelCase), luôn có `eventId`, `eventType`, `occurredAt`, `correlationId`.
- Tên topic và key theo đúng bảng ở mục 4 của `docs/PLAN.md`. Tên topic để trong hằng số tại `src/Shared`, không hard-code chuỗi rải rác.
- Consumer: `EnableAutoCommit = false`, chỉ commit offset sau khi xử lý xong và ghi DB thành công.
- Producer: `EnableIdempotence = true`, `Acks = All`.

## Lệnh thường dùng

```bash
make up                       # Kafka, Kafka UI (localhost:8080), Postgres, Redis + tạo topic
make topics                   # Xem topic và partition
make reset                    # Xoá sạch dữ liệu (down -v)
dotnet build TransferMoney.slnx
dotnet test TransferMoney.slnx
```
