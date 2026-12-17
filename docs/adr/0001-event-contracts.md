# ADR 0001 – Hợp đồng event (event contracts)

- Trạng thái: Đã chấp nhận
- Ngày: 2026-12-17
- Code: `src/Shared/Contracts/`

## Bối cảnh

Ba service chỉ nói chuyện với nhau qua Kafka. Cần thống nhất: một topic chứa mấy loại event, payload định dạng gì, key là gì, và chống trùng ra sao. Đây là dự án học, nên ưu tiên thiết kế giúp *nhìn thấy* khái niệm Kafka hơn là thiết kế gọn.

## Quyết định

### 1. Mỗi topic domain chỉ chứa đúng một loại event

- Ví dụ `account.debited` chỉ chứa `AccountDebited`. Bảng ánh xạ `eventType ↔ CLR type ↔ topic` nằm ở `EventTypes.All`.
- Lý do: nhìn Kafka UI là biết topic chứa gì; consumer đơn giản; dễ quan sát lag theo từng bước của saga.
- Đánh đổi: thứ tự giữa *các topic khác nhau* không được đảm bảo (ví dụ `account.debited` và `account.credited` của cùng một transfer có thể tới Transfer Service lệch thứ tự). Transfer Service phải xử lý trạng thái sao cho chịu được việc này (ví dụ nhận `credited` trước `debited` vẫn đi tới `COMPLETED`).
- Ngoại lệ: topic `*.retry` và `*.dlq` chứa **bản sao nguyên byte** của message gốc (không parse lại, vì message có thể là JSON hỏng), giữ nguyên key, kèm header `x-original-topic`, `x-retry-count`, `x-error` (hằng số trong `MessageHeaders`).

### 2. JSON phẳng, System.Text.Json, camelCase

- Không có envelope lồng nhau: các trường chung `eventId`, `eventType`, `occurredAt`, `correlationId` đứng đầu, sau đó là trường riêng của event.
- `eventType` là tên cố định (`"TransferRequested"`), không lấy từ tên class C#, để đổi tên class không làm vỡ contract.
- `eventType` cũng được gửi trong header Kafka `eventType` để consumer có thể định tuyến mà không cần parse JSON.
- Tiền là `decimal`, ghi ra JSON dạng số (`100.50`), không dùng `double`.
- Các trường nghiệp vụ là `required`: thiếu trường thì deserialize ném `JsonException` → coi là poison message → đưa vào DLQ.
- Các trường chung cũng bắt buộc khi **đọc**: thiếu `eventId`, `occurredAt` hoặc `correlationId`, hoặc `eventId`/`correlationId` bằng `Guid.Empty` → `JsonException` → DLQ. Lý do: nếu thiếu `eventId` mà lại tự sinh GUID mới, mỗi lần giao lại message sẽ có id khác nhau, `processed_messages` không chặn được, và tài khoản bị trừ tiền hai lần.
- Khi **tạo** event trong code thì `EventId` (GUID mới) và `OccurredAt` (giờ UTC hiện tại) có giá trị mặc định, nên chỉ cần `new AccountDebited { CorrelationId = ..., ... }`. Giá trị mặc định chỉ dùng lúc tạo, không bao giờ dùng lúc deserialize (`[JsonRequired]` + kiểm tra trong `IJsonOnDeserialized` ở `IntegrationEvent`).
- `EventSerializer` cung cấp `Serialize`/`Deserialize` (tự chọn type theo `eventType`) và `SerializeMessage`/`DeserializeMessage` cho message không phải event (như `HelloMessage`).
- Không dùng Schema Registry (ngoài phạm vi MVP).

### 3. Key theo topic

| Topic | Key | Lý do |
|---|---|---|
| `transfer.requested` | `fromAccountId` | Các lệnh trừ tiền của một tài khoản vào cùng partition → được xử lý theo thứ tự gửi |
| `account.credit-requested` | `toAccountId` | Tương tự cho các lệnh cộng tiền của một tài khoản |
| `account.refund-requested` | `fromAccountId` | Tương tự cho các lệnh hoàn tiền của tài khoản nguồn |
| `account.debited/debit-failed/credited/credit-failed/refunded`, `transfer.completed/failed` | `transferId` | Event kết quả thuộc về một transfer; key theo transfer để các event của một transfer cùng topic giữ thứ tự |
| `*.retry`, `*.dlq` | key gốc | Các topic này chỉ có 1 partition nên key không ảnh hưởng việc chia partition; giữ key để biết message thuộc tài khoản nào và để khi publish lại về topic gốc, message vào đúng partition cũ |

**Giới hạn của key:** key chỉ cho thứ tự **trong một partition của một topic**. Trừ, cộng và hoàn tiền của cùng một tài khoản nằm trên 3 topic khác nhau nên vẫn có thể chạy song song; message đi qua retry topic cũng mất thứ tự so với topic gốc. Tính đúng của số dư vì vậy dựa vào DB (`UPDATE` có điều kiện, unique index trên ledger), không dựa vào key. Xem ADR 0002.

Key được ghi dạng chuỗi GUID (`Guid.ToString()`, dạng `"D"`). Producer tự chọn key theo bảng trên; XML doc của từng record cũng ghi rõ topic và key.

### 4. Chống trùng bằng `eventId`

- `eventId` (GUID) sinh một lần khi tạo event và **không đổi** khi gửi lại (outbox retry, retry topic, replay).
- Consumer ghi `eventId` vào bảng `processed_messages` trong cùng transaction với thay đổi nghiệp vụ; gặp lại `eventId` đã có thì bỏ qua rồi commit offset.
- `correlationId` = `transferId`, dùng để nối các event của một saga (log, tra cứu), không dùng để chống trùng.

### 5. Compensation tách thành bước riêng

Khi cộng tiền thất bại, Account Service publish **hai** message: `AccountCreditFailed` (báo Transfer Service) và `RefundRequested` (key = `fromAccountId`). Bước hoàn tiền consume `account.refund-requested`, ghi ledger `REFUND`, rồi publish `AccountRefunded` (chép `reason` từ `RefundRequested`). Transfer Service chỉ chuyển transfer sang `FAILED` và publish `transfer.failed` sau khi nhận `AccountRefunded`.

Lý do: hoàn tiền là một thay đổi số dư của tài khoản nguồn, có key là tài khoản đó, giống như lệnh trừ tiền. Tách thành bước riêng giúp nhìn rõ compensation trên Kafka UI. Nó **không** làm cho mọi thay đổi số dư của một tài khoản chạy tuần tự (khác topic thì có thể song song); tính đúng của số dư do ADR 0002 đảm bảo.

`AccountRefunded` có `reason` vì `account.credit-failed` và `account.refunded` là hai topic khác nhau: `refunded` có thể tới Transfer Service **trước** `credit-failed`, và khi đó Transfer Service vẫn cần lý do để ghi `failure_reason`.

### 6. Máy trạng thái của transfer

Trạng thái: `PENDING` → (`DEBITED`) → (`REFUNDING`) → `COMPLETED` | `FAILED`.

- `DEBITED`: đã trừ tiền nguồn, chờ cộng tiền đích.
- `REFUNDING`: cộng tiền thất bại, chờ hoàn tiền cho nguồn.
- `COMPLETED` và `FAILED` là trạng thái **hấp thụ** (absorbing): không bao giờ rời khỏi chúng.

Các event kết quả của một transfer nằm trên 5 topic khác nhau nên có thể tới **lệch thứ tự** so với thứ tự chúng được tạo (`debited` → `credited`, hoặc `debited` → `credit-failed` → `refunded`). Bảng dưới đây xử lý mọi thứ tự tới. "Publish" nghĩa là ghi vào outbox trong cùng transaction.

| Trạng thái hiện tại ↓ / Event → | `AccountDebited` | `AccountDebitFailed` | `AccountCredited` | `AccountCreditFailed` | `AccountRefunded` |
|---|---|---|---|---|---|
| `PENDING` | → `DEBITED` | → `FAILED`, publish `TransferFailed` | → `COMPLETED`, publish `TransferCompleted` (credited tới trước debited) | → `REFUNDING` (credit-failed tới trước debited) | → `FAILED`, publish `TransferFailed` với `reason` từ event |
| `DEBITED` | no-op (trùng) | no-op, log lỗi (không thể xảy ra) | → `COMPLETED`, publish `TransferCompleted` | → `REFUNDING` | → `FAILED`, publish `TransferFailed` (refunded tới trước credit-failed) |
| `REFUNDING` | no-op (tới muộn) | no-op, log lỗi | no-op, log lỗi (không thể xảy ra) | no-op (trùng) | → `FAILED`, publish `TransferFailed` |
| `COMPLETED` | no-op | no-op, log lỗi | no-op (trùng) | no-op, log lỗi | no-op, log lỗi |
| `FAILED` | no-op (tới muộn) | no-op (trùng) | no-op, log lỗi | no-op (tới muộn) | no-op (trùng) |

Quy tắc chung:

- **No-op vẫn ghi `processed_messages` và vẫn commit offset.** Event tới muộn không phải poison message, không đưa vào retry/DLQ, nếu không consumer sẽ kẹt mãi ở message đó.
- "Không thể xảy ra" (ví dụ vừa `debit-failed` vừa `debited` cho cùng một transfer) bị chặn bởi Account Service (unique index ledger, ADR 0002). Nếu vẫn gặp thì log mức Error để điều tra, nhưng không đổi trạng thái.
- `failure_reason` lấy từ event đưa transfer sang `FAILED` (`AccountDebitFailed.reason` hoặc `AccountRefunded.reason`). Nếu nhận `AccountCreditFailed` trước thì cũng có thể ghi `failure_reason` ngay lúc sang `REFUNDING`.
- Câu `UPDATE` đổi trạng thái có điều kiện `WHERE status IN (...)` theo đúng bảng trên (ADR 0002 mục 4).

## Hệ quả

- `AccountRefunded` có thêm trường bắt buộc `reason` (contract chưa phát hành nên không tính là thay đổi phá vỡ).
- Thêm 2 topic so với kế hoạch ban đầu: `account.refund-requested`, `account.refunded` (đã cập nhật `docs/PLAN.md` mục 4), và topic demo `demo.hello` cho giai đoạn 1.
- Script tạo topic cần tạo đủ các topic trong `Topics.All`.
- Thêm event mới = thêm record + hằng số trong `EventTypes` + một dòng trong `EventTypes.All` + topic mới trong `Topics`.
- Đổi tên field hoặc `eventType` là thay đổi phá vỡ contract: chỉ được thêm field mới (consumer cũ bỏ qua field lạ).

## Câu hỏi mở

- Có cần retry/DLQ cho `account.credit-requested` và `account.refund-requested` không? Hiện chỉ có cho `transfer.requested` theo kế hoạch; nếu cần thì đặt theo cùng quy ước `<topic>.retry` / `<topic>.dlq`.
