# Transfer Money - Web (React + Vite + TypeScript)

Giao diện đơn giản để thử luồng chuyển tiền: danh sách tài khoản, form chuyển tiền (có `Idempotency-Key`),
lịch sử chuyển tiền cập nhật realtime qua SignalR, và sổ cái (ledger) theo tài khoản.

## Chạy

```bash
cd web
npm install
npm run dev     # http://localhost:5173
npm run build   # type-check + build production
```

## Các service cần chạy

| Service | Cổng | Dùng cho |
|---|---|---|
| AccountService | 5002 | `/api/accounts` (danh sách, ledger) |
| TransferService | 5001 | `/api/transfers` (tạo, lịch sử) |
| NotificationService | 5003 | SignalR hub `/hubs/transfers` |

Cần thêm hạ tầng (Kafka, Postgres, Redis) - xem README gốc / `docker-compose.yml`.

Vite dev server proxy sẵn các đường dẫn trên (xem `vite.config.ts`), nên trình duyệt chỉ gọi `localhost:5173`.
`VITE_API_URL` là MỘT base URL dùng chung cho mọi call (REST + SignalR), chỉ đặt khi chạy sau một reverse proxy/gateway
duy nhất route `/api/accounts`, `/api/transfers` và `/hubs` tới đúng service. Không trỏ nó vào một service đơn lẻ vì
3 service chạy trên 3 cổng khác nhau. Mặc định (rỗng) dùng Vite dev proxy (xem `.env.example`).

## Demo idempotency

- Mỗi lần bấm "Gửi" tạo `Idempotency-Key` mới (`crypto.randomUUID()`); nếu lỗi mạng, bấm lại sẽ dùng lại cùng key.
- Nút "Gửi lại cùng key" gửi lại đúng key và body trước đó: server trả lại kết quả cũ với header
  `Idempotent-Replayed: true` và không tạo giao dịch mới.
