# ADR 0002 – An toàn đồng thời khi thay đổi số dư

- Trạng thái: Đã chấp nhận
- Ngày: 2026-12-17
- Liên quan: ADR 0001 (mục 3, 5, 6), `docs/PLAN.md` mục 5 và 10

## Bối cảnh

Bản đầu của ADR 0001 và PLAN viết rằng chỉ cần key = `accountId` là mọi thay đổi số dư của một tài khoản được xử lý tuần tự. **Điều đó sai.** Kafka chỉ đảm bảo thứ tự **trong một partition của một topic**. Số dư của tài khoản X bị thay đổi từ ba topic khác nhau:

| Thay đổi | Topic | Key |
|---|---|---|
| Trừ tiền (X là tài khoản nguồn) | `transfer.requested` | `fromAccountId` = X |
| Cộng tiền (X là tài khoản đích) | `account.credit-requested` | `toAccountId` = X |
| Hoàn tiền (X là tài khoản nguồn) | `account.refund-requested` | `fromAccountId` = X |

Ba topic có partition riêng và consumer riêng (có thể ở các instance khác nhau), nên một lệnh trừ và một lệnh cộng cho cùng X **có thể chạy song song**. Ngay trong một topic cũng có lúc hai consumer cùng xử lý một partition: khi rebalance, consumer cũ có thể vẫn đang xử lý dở message lúc partition đã được giao cho consumer mới (consumer "zombie").

Nếu code đọc số dư, tính trong C# rồi ghi lại (read-modify-write) thì sẽ bị **lost update**: hai giao dịch cùng đọc `balance = 100`, mỗi bên ghi lại giá trị của mình, và một thay đổi bị mất.

## Quyết định

### 1. Key chỉ để có thứ tự theo từng partition, không để chống race

Key = `accountId` vẫn giữ (ADR 0001 mục 3). Nó giúp các lệnh **trừ tiền** của một tài khoản đi theo thứ tự gửi (quan trọng khi số dư sát mức, ví dụ lệnh nào trước thì được trừ trước) và giúp quan sát partition. Nhưng tính đúng của số dư **không được** dựa vào key.

### 2. Mọi thay đổi số dư là một câu `UPDATE` có điều kiện, nguyên tử

Account Service không đọc số dư ra rồi ghi lại. Mỗi thay đổi là một câu lệnh SQL duy nhất (EF Core `ExecuteUpdateAsync` hoặc SQL thuần), chạy trong cùng transaction với ledger, `processed_messages` và outbox:

```sql
-- Trừ tiền
UPDATE accounts
SET balance = balance - @amount, version = version + 1, updated_at = now()
WHERE id = @id AND status = 'ACTIVE' AND balance >= @amount;
-- 0 dòng bị ảnh hưởng => không trừ được: đọc lại tài khoản để biết lý do
-- (không tồn tại / bị khoá / không đủ tiền) rồi publish AccountDebitFailed.

-- Cộng tiền
UPDATE accounts
SET balance = balance + @amount, version = version + 1, updated_at = now()
WHERE id = @id AND status = 'ACTIVE';
-- 0 dòng => AccountCreditFailed + RefundRequested.

-- Hoàn tiền: không kiểm tra status, vì tiền phải được trả lại kể cả khi tài khoản nguồn vừa bị khoá.
UPDATE accounts
SET balance = balance + @amount, version = version + 1, updated_at = now()
WHERE id = @id;
```

Vì sao đúng: trong Postgres (mức cô lập mặc định Read Committed), `UPDATE` khoá dòng; nếu dòng đang bị transaction khác khoá thì nó chờ, rồi **đánh giá lại `WHERE` trên giá trị mới nhất**. Hai lệnh trừ chạy song song không bao giờ cùng thấy số dư cũ.

Phương án thay thế được chấp nhận: nếu code dùng entity được EF theo dõi (`SaveChanges`), cột `version` **phải** được cấu hình là concurrency token (`IsConcurrencyToken()`). Khi gặp `DbUpdateConcurrencyException`: rollback, coi là **lỗi tạm thời có thể retry** (xử lý lại message, không commit offset, không đưa vào DLQ). Không được dùng `SaveChanges` khi `version` chưa phải concurrency token.

Cột `version` luôn được tăng ở cả hai cách, để dễ quan sát số lần thay đổi.

### 3. Các lớp bảo vệ ở mức DB

| Lớp | Ràng buộc | Chặn được gì |
|---|---|---|
| 1 | PK `processed_messages(event_id, consumer_group)` (ADR 0003) | Xử lý lại cùng một message (redelivery, replay) |
| 2 | Unique index `ledger_entries(transfer_id, type)` | Trừ/cộng/hoàn tiền hai lần cho cùng một transfer, kể cả khi lớp 1 bị lọt (ví dụ cùng một lệnh nhưng `eventId` khác) |
| 3 | `CHECK (balance >= 0)` trên `accounts` | Số dư âm do lỗi logic |

Khi transaction vi phạm lớp 1 hoặc lớp 2 (unique violation, SQLSTATE `23505`): rollback, coi là message trùng, **commit offset** và không publish gì thêm (lần xử lý trước đã ghi outbox rồi). Vi phạm lớp 3 là bug: log lỗi và đưa message vào retry/DLQ.

### 4. Cập nhật trạng thái transfer cũng dùng điều kiện

Transfer Service consume 5 topic kết quả. Các event của **cùng một transfer** nằm trên các topic khác nhau nên cũng có thể được xử lý song song. Việc đổi trạng thái là `UPDATE transfers SET status = @new ... WHERE id = @id AND status IN (@allowedFrom...)` theo bảng chuyển trạng thái ở ADR 0001 mục 6; 0 dòng ảnh hưởng thì đọc lại trạng thái và xử lý như "event đến muộn" (no-op, vẫn commit offset).

## Hệ quả

- Backend phải viết thay đổi số dư bằng `UPDATE` có điều kiện (hoặc concurrency token), không dùng read-modify-write.
- Migration của `account_db` cần thêm: unique index `ledger_entries(transfer_id, type)` và `CHECK (balance >= 0)`.
- Thí nghiệm 3 (PLAN mục 10) được viết lại: nó chứng minh vai trò của **DB**, còn key chỉ quyết định thứ tự.
- Unique index trên ledger nghĩa là một transfer chỉ có tối đa một dòng `DEBIT`, một `CREDIT`, một `REFUND`. Điều này đúng với saga hiện tại.
