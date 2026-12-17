# Bài học Kafka

Mỗi giai đoạn của dự án có một bài học tiếng Việt, do `kafka-tutor` viết sau khi giai đoạn hoàn thành. Cấu trúc mỗi bài: Đã làm gì, Khái niệm Kafka, Vì sao làm như vậy, Tự kiểm chứng, Bài tập.

| Bài | Giai đoạn | Nội dung |
|---|---|---|
| [00 – Hạ tầng Kafka](00-ha-tang-kafka.md) | Phase 0 | Broker, KRaft, hai listener (host vs container), topic/partition/replication factor, vì sao tắt auto-create, tour Kafka UI |
| [01 – Hello Kafka](01-hello-kafka.md) | Phase 1 | Producer (key, partition, Acks=All, idempotence), consumer (group, offset, commit thủ công, rebalance), at-least-once, thứ tự trong partition, murmur2 vs CRC32, consumer sống sót khi thiếu topic |
| [02 – Happy path: saga choreography](02-happy-path-saga.md) | Phase 2 | Saga không nhạc trưởng, key từng event, consumer group theo service, vòng lặp `KafkaConsumerWorker` (commit sau DB, seek + backoff), state machine và event lệch thứ tự, `UPDATE` có điều kiện, dual-write (mồi cho outbox phase 3) |
| [03 – Outbox và idempotent consumer](03-outbox-idempotency.md) | Phase 3 | Dual-write và cách outbox đóng từng lỗ, relay (`SKIP LOCKED`, dừng batch khi lỗi, at-least-once), inbox `processed_messages` và exactly-once effect, vì sao idempotent producer không đủ, crash ở từng bước, các giới hạn (thứ tự id, dòng độc, đổi tên group), thí nghiệm tắt Kafka và replay |
| [04 – Compensation, retry và DLQ](04-saga-compensation-retry-dlq.md) | Phase 4 | Hoàn tiền (credit-failed → refund, vì sao refund không kiểm tra status, `DEBITED → REFUNDING → FAILED`), phân loại lỗi (nghiệp vụ / tạm thời / vĩnh viễn / poison), retry topic vs retry tại chỗ (head-of-line blocking), Pause/Seek/Resume, header metadata, DLQ + replay an toàn nhờ inbox, đánh đổi mất thứ tự theo key |
| [05 – Redis, idempotency và realtime](05-redis-idempotency-realtime.md) | Phase 5 | Idempotency-Key với `SET NX` (khác producer idempotence và inbox, hash request -> replay/409/422, fail-closed 503, timeout không phải `RedisException`, commit mơ hồ giữ claim), cache-aside (evict sau commit, `X-Cache`, không dùng cache cho quyết định về tiền), Notification Service + SignalR (group theo topic, `AutoOffsetReset.Latest` và gotcha, không cần inbox), retry topic dùng chung nhiều group (`x-consumer-group`), gộp trạng thái theo rank ở UI |
| [06 – Thí nghiệm và tổng kết](06-thi-nghiem.md) | Phase 6 | Bảy thí nghiệm với số liệu thật (rebalance và consumer thứ 4 nằm không, kill consumer + inbox, 100 transfer song song, key random, trộn trừ/cộng, lost update B = 1050 vs 1000, tắt Kafka + outbox, poison/retry 5s/30s/120s/DLQ/replay, reset offset, consumer lag), các chỗ lệch so với PLAN, tổng kết khoá học và bước tiếp theo |

Đây là bài cuối của khoá.
